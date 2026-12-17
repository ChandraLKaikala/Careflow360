"""Executable patient-disjoint ML evaluation tests plus Free Edition source contracts.

These do not run Databricks serverless, MLflow registration, or Spark SQL.
"""
import ast
import hashlib
import pathlib
import re
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import yaml

from test_release_sequence_and_lifecycle import nodes_from_source

ROOT = pathlib.Path(__file__).resolve().parents[1]
ML = ROOT / "src/notebooks/04_train_triage_model.py"
JOB = ROOT / "resources/03_jobs.yml"


def get_group_split():
    tree = ast.parse(ML.read_text(encoding="utf-8"))
    fn = next(
        n for n in ast.walk(tree)
        if isinstance(n, ast.FunctionDef) and n.name == "split_patient_holdout"
    )
    policy = next(n for n in tree.body if isinstance(n, ast.Assign)
                  and getattr(n.targets[0], "id", None) == "PATIENT_PARTITION")
    namespace = {"hashlib": hashlib, "PATIENT_PARTITION": ast.literal_eval(policy.value)}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(ML), "exec"), namespace)
    return namespace["split_patient_holdout"]


class FreeEditionMlTests(unittest.TestCase):
    @staticmethod
    def multiple_encounters():
        # Fifty patients with four different encounters and all 5 acuity
        # classes; a naive row split would leak patient IDs into both sets.
        ids = [f"P{i:04d}" for i in range(50) for _ in range(4)]
        X = pd.DataFrame({"age": [i % 65 for i in range(200)],
                          "systolic_bp": [110 + i % 30 for i in range(200)]})
        y = pd.Series([(i // 4) % 5 + 1 for i in range(200)])
        patients = pd.Series(ids)
        return X, y, patients

    def test_patient_groups_never_leak_across_train_test(self):
        X, y, patients = self.multiple_encounters()
        fn = get_group_split()
        result = fn(X, y, patients)
        a, b, y_a, y_b, train_ids, test_ids = result
        self.assertEqual(len(a) + len(b), 200)
        self.assertEqual(len(y_a) + len(y_b), 200)
        self.assertEqual(train_ids & test_ids, set())
        self.assertEqual(train_ids | test_ids, set(patients))
        self.assertEqual(set(patients.iloc[a.index]), train_ids)
        self.assertEqual(set(patients.iloc[b.index]), test_ids)
        self.assertGreater(len(test_ids), 0)
        # Using the same patient identity gives exactly the same held-out patients.
        self.assertEqual(result[5], fn(X, y, patients)[5])

    def test_patient_partition_is_stable_as_sample_grows_and_changes_order(self):
        split = get_group_split()
        def groups(ids):
            patients = pd.Series(ids)
            return split(pd.DataFrame({"age": range(len(ids))}),
                         patients.index.to_series() % 5 + 1, patients)[-2:]
        patients = [f"p{i:04d}" for i in range(1100)]
        train, test = groups(patients[:1000])
        new_train, new_test = groups(patients[::-1] + patients[:100])
        self.assertFalse(train & new_test)
        self.assertFalse(test & new_train)
        self.assertEqual(new_test, {p for p in patients if hashlib.sha256(
            ("careflow-patient-v1:" + p).encode("utf-8")).digest()[0] < 64})
        for value in (None, "  ", " padded", "padded ", 123):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "patient"):
                groups([*patients, value])

    def test_incumbent_partition_needs_matching_version_and_source_run(self):
        policy = "careflow-patient-v1"
        evidence = nodes_from_source(ML, {"incumbent_partition_evidence"}, {
            "PATIENT_PARTITION": policy, "re": re, "model_code_revision": "a" * 64,
            "full_model_name": "cat.demo.model",
        })["incumbent_partition_evidence"]
        registry = Mock()
        self.assertEqual(evidence(None, registry), "NO_INCUMBENT")
        champion = SimpleNamespace(status="READY", run_id="origin", version="29", tags={})
        self.assertEqual(evidence(champion, registry), "UNKNOWN")
        registry.get_run.assert_not_called()
        champion.tags = {"careflow_patient_partition": policy, "careflow_model_code_revision": "a" * 64,
                         "careflow_registered_model": "cat.demo.model", "careflow_training_manifest": "b" * 64,
                         "careflow_train_cohort": "c" * 64, "careflow_test_cohort": "d" * 64}
        run = registry.get_run.return_value
        run.info.status, run.info.run_id = "FINISHED", "origin"
        run.data.params = {"train_test_strategy": policy}
        run.data.tags = {**champion.tags, "release_decision": "promoted", "registered_model_version": "29"}
        self.assertEqual(evidence(champion, registry), "MATCHING_PARTITION_POLICY")
        for train, test in (("c" * 64, "c" * 64), (hashlib.sha256(b"[]").hexdigest(), "d" * 64)):
            with self.subTest(train=train, test=test):
                for tags in (champion.tags, run.data.tags):
                    tags.update(careflow_train_cohort=train, careflow_test_cohort=test)
                self.assertEqual(evidence(champion, registry), "UNKNOWN")
        for tags in (champion.tags, run.data.tags):
            tags.update(careflow_train_cohort="c" * 64, careflow_test_cohort="d" * 64)
        for key in (*champion.tags, "registered_model_version"):
            original = run.data.tags.pop(key)
            self.assertEqual(evidence(champion, registry), "UNKNOWN")
            run.data.tags[key] = original
        run.info.run_id = "another"
        self.assertEqual(evidence(champion, registry), "UNKNOWN")
        registry.get_run.side_effect = PermissionError
        with self.assertRaises(PermissionError):
            evidence(champion, registry)

    def test_verification_digest_binds_new_split_without_changing_legacy_receipts(self):
        import json
        digest = nodes_from_source(ML, {"verification_digest"})["verification_digest"]
        legacy = {"careflow_training_manifest": "sha", "careflow_model_code_revision": "revision"}
        old_bytes = json.dumps(["run", "sha", "revision", {}], separators=(",", ":")).encode()
        self.assertEqual(digest("run", legacy, {}), hashlib.sha256(old_bytes).hexdigest())
        evidence = {"careflow_patient_partition": "careflow-patient-v1",
                    "careflow_incumbent_partition": "UNKNOWN", "careflow_evaluated_champion": "19:old",
                    "careflow_train_cohort": "a" * 64, "careflow_test_cohort": "b" * 64}
        context = {**legacy, **evidence}
        expected = digest("run", context, {})
        self.assertNotEqual(expected, digest("run", legacy, {}))
        for key in evidence:
            self.assertNotEqual(expected, digest("run", {**context, key: "changed"}, {}))
        del context["careflow_test_cohort"]
        with self.assertRaisesRegex(RuntimeError, "partition"):
            digest("run", context, {})

    def test_too_few_training_classes_fails(self):
        X = pd.DataFrame({"age": list(range(20))})
        y = pd.Series([3] * 20)
        patients = pd.Series([f"P{i}" for i in range(20)])
        with self.assertRaisesRegex(ValueError, "diversity"):
            get_group_split()(X, y, patients)

    def test_free_edition_job_limits(self):
        root_job = yaml.safe_load(JOB.read_text(encoding="utf-8"))["resources"]["jobs"]["careflow360_job"]
        for job in (root_job,):
            tasks = {t["task_key"]: t for t in job["tasks"]}
            ml = tasks["train_triage_model"]["notebook_task"]["base_parameters"]
            self.assertEqual(ml["max_local_rows"], "4000")
            self.assertEqual(job["max_concurrent_runs"], 1)
        helper = (ROOT / "src/notebooks/08_upgrade_existing_daily_job.py").read_text(encoding="utf-8")
        self.assertIn('str(min(4000, int(old_parameters.get("max_local_rows", "4000"))))', helper)
        self.assertIn('"split_patient_holdout"', helper)

    def test_streamlit_optional_app_does_not_require_arrow(self):
        source = (ROOT / "extensions/app/src/app.py").read_text(encoding="utf-8")
        self.assertIn("cursor.fetchmany(limit + 1)", source)
        self.assertIn("pd.DataFrame.from_records(", source)
        self.assertNotIn("fetchall_arrow(", source)
        self.assertNotIn("SELECT patient_id", source)

    def test_source_is_bounded_and_scores_only_new_patients(self):
        source = ML.read_text(encoding="utf-8")
        self.assertIn('widget("max_local_rows", "4000")', source)
        self.assertIn('F.xxhash64("patient_id", "encounter_id")', source)
        self.assertIn(".limit(max_local_rows + 1)", source)
        self.assertIn("training_capped", source)
        self.assertIn('encounter_keys, "left_anti"', source)
        self.assertIn("if new_encounter_count:", source)
        self.assertIn("ensure_current_patient_coverage(score_pdf, new_encounter_count)", source)
        self.assertIn("approved_pipeline.predict(pdf[features])", source)
        self.assertIn("candidate_wins_same_holdout", source)
        self.assertIn('n_jobs=2,', source)
        self.assertIn('DummyClassifier(strategy="most_frequent")', source)
        self.assertIn("balanced_accuracy_score(y_test, pred)", source)
        self.assertIn('train_test_strategy": PATIENT_PARTITION', source)
        self.assertNotIn('model_selection import train_test_split', source)
        self.assertNotIn('.mode("overwrite")', source)


if __name__ == "__main__":
    unittest.main(verbosity=2)


class RegistryEnvironmentCompatibilityTests(unittest.TestCase):
    def test_score_environment_pins_verified_artifact_dependencies(self):
        import tomllib
        source = ML.read_text(encoding="utf-8")
        metadata = source.split("# /// script\n",1)[1].split("# ///\n",1)[0]
        config = tomllib.loads("\n".join(line.removeprefix("# ") for line in metadata.splitlines()))
        self.assertEqual(set(config["dependencies"]),{
            "mlflow-skinny[databricks]==3.18.1", "databricks-sdk==0.174.0", "scikit-learn==1.7.2"})
        self.assertEqual(config["tool"]["databricks"]["environment"]["environment_version"],"6")
        self.assertIn('os.environ["MLFLOW_USE_DATABRICKS_SDK_MODEL_ARTIFACTS_REPO_FOR_UC"] = "true"',source)
        self.assertIn('mlflow.set_registry_uri("databricks-uc")',source)
