"""Model release identity follows the source bytes, independent of deployment SHA."""

from copy import deepcopy
from hashlib import sha256
from pathlib import Path
import runpy
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src/notebooks/04_train_triage_model.py"


class ModelSourceRevisionTests(unittest.TestCase):
    def setUp(self):
        config = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
        self.revision = config["variables"]["model_code_revision"]["default"]
        self.job = yaml.safe_load((ROOT / "resources/03_jobs.yml").read_text(encoding="utf-8"))["resources"]["jobs"]["careflow360_job"]
        self.trainer = next(task for task in self.job["tasks"] if task["task_key"] == "train_triage_model")
        self.parameters = self.trainer["notebook_task"]["base_parameters"]

    def test_job_tracks_exact_notebook_bytes(self):
        self.assertEqual(self.parameters["model_code_revision"], "${var.model_code_revision}")
        self.assertEqual(self.revision, sha256(SOURCE.read_bytes()).hexdigest())

    def test_current_careflow_has_an_intentional_parent_deadline(self):
        release = runpy.run_path(str(ROOT / ".github/databricks_release_check.py"))
        name = "jobs.careflow360_job"
        budget = release["configured_job_budget"](self.job, name)
        self.assertEqual(budget["attempt_envelope_seconds"], 6000)
        self.assertEqual(budget["job_deadline_seconds"], 3000)
        self.assertEqual(budget["critical_path"], (
            "generate_sample_events", "refresh_lakehouse", "create_presentation_views",
            "train_triage_model", "validate_project", "maintenance",
        ))
        self.assertIn("maintenance", budget["auto_optimized_tasks"])
        release["check_job_timeouts"](self.job, deepcopy(self.job), name)
        for limit in ({"timeout_seconds": 1501}, {"max_retries": 1}):
            candidate = deepcopy(self.job)
            next(task for task in candidate["tasks"] if task["task_key"] == "train_triage_model").update(limit)
            with self.subTest(limit=limit), self.assertRaisesRegex(SystemExit, "attempt envelope exceeds"):
                release["check_job_timeouts"](candidate, candidate, name)

    def test_temporal_shadow_uses_training_source_revision(self):
        script = (ROOT / "scripts/submit_temporal_training_check.py").read_text(encoding="utf-8")
        self.assertIn("revision = sha256(source_bytes).hexdigest()", script)
        self.assertIn('"model_code_revision":revision', script)
        self.assertNotIn("rev-parse", script)

    def test_temporal_launcher_has_bounded_cli_and_no_automatic_retry(self):
        source = (ROOT / "scripts/submit_temporal_training_check.py").read_text(encoding="utf-8")
        self.assertEqual(source.count("check=True,timeout=60"), 2)
        self.assertIn("text=True,timeout=90", source)
        self.assertIn("Submission outcome uncertain; do not resubmit", source)
        self.assertIn("Idempotency token:", source)

    def test_resolved_target_keeps_the_same_digest_across_git_commits(self):
        release = runpy.run_path(str(ROOT / ".github/databricks_release_check.py"))
        self.parameters["model_code_revision"] = self.revision
        configuration = {
            "bundle": {"git": {"commit": "abc"}},
            "resources": {"jobs": {"careflow360_job": self.job}},
        }
        release["check_compatibility"](configuration)
        next_commit = deepcopy(configuration)
        next_commit["bundle"]["git"]["commit"] = "def"
        release["check_compatibility"](next_commit)
        for parameter in ("job_started_at_ms", "scoring_job_run_id"):
            missing_job_identity = deepcopy(configuration)
            tasks = missing_job_identity["resources"]["jobs"]["careflow360_job"]["tasks"]
            training_task = next(task for task in tasks if task["task_key"] == "train_triage_model")
            training_task["notebook_task"]["base_parameters"].pop(parameter)
            with self.assertRaisesRegex(SystemExit, "training provenance"):
                release["check_compatibility"](missing_job_identity)
        self.parameters["model_code_revision"] = "0" * 64
        with self.assertRaisesRegex(SystemExit, "model revision must match"):
            release["check_compatibility"](configuration)


if __name__ == "__main__":
    unittest.main()
