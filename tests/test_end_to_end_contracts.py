"""Offline executable tests for CareFlow360 inputs, outputs, and DAB wiring.

No Spark cluster is involved; live pipeline and model runs require Databricks.
"""
from __future__ import annotations

import ast
import contextlib
import io
import json
import pathlib
import sys
import types
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
GENERATOR = ROOT / "src/notebooks/01_generate_sample_data.py"
VIEWS = ROOT / "src/notebooks/03_create_views.py"
POLICY = ROOT / "src/notebooks/05_create_policy_docs.py"


class CheckpointResetProtectionTest(unittest.TestCase):
    def test_all_checkpoint_owned_tables_disallow_full_refresh(self):
        protected = set()
        for pipeline_name in ("01_bronze.py", "02_silver.py"):
            source = ast.parse((ROOT / "src/pipelines" / pipeline_name).read_text(encoding="utf-8"))
            properties = {
                target.id: ast.literal_eval(node.value)
                for node in source.body if isinstance(node, ast.Assign)
                for target in node.targets
                if isinstance(target, ast.Name) and target.id == "CHECKPOINT_TABLE_PROPERTIES"
            }
            for node in ast.walk(source):
                if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                    continue
                if not isinstance(node.func.value, ast.Name) or node.func.value.id != "dp":
                    continue
                if node.func.attr not in {"table", "create_streaming_table"}:
                    continue
                arguments = {item.arg: item.value for item in node.keywords}
                protected.add(ast.literal_eval(arguments["name"]))
                self.assertEqual(properties[arguments["table_properties"].id]["pipelines.reset.allowed"], "false")
        self.assertEqual(protected, {
            "bronze_triage", "bronze_vitals", "bronze_adt", "bronze_chief_complaints",
            "silver_triage", "silver_vitals", "silver_adt", "silver_chief_complaints",
            "silver_patient_location_history",
        })


class FakeWidgets:
    def __init__(self, values):
        self.values = dict(values)

    def text(self, name, default, label=None):
        self.values.setdefault(name, str(default))

    def get(self, name):
        return self.values[name]


class FakeFs:
    def __init__(self):
        self.files = {}
        self.rm_called = False
        self.dirs = set()

    def mkdirs(self, path):
        self.dirs.add(path)
        self.dirs.update(str(parent) for parent in pathlib.PurePosixPath(path).parents)
        return True

    def ls(self, path):
        if path not in self.dirs:
            raise FileNotFoundError(path)
        prefix = path.rstrip("/") + "/"
        files = [
            types.SimpleNamespace(name=p.removeprefix(prefix))
            for p in sorted(self.files)
            if p.startswith(prefix) and "/" not in p[len(prefix):]
        ]
        dirs = [
            types.SimpleNamespace(name=p.removeprefix(prefix) + "/")
            for p in sorted(self.dirs)
            if p.startswith(prefix) and "/" not in p[len(prefix):]
        ]
        return files + dirs

    def put(self, path, content, overwrite=False):
        if path in self.files and not overwrite:
            raise FileExistsError(path)
        self.files[path] = content
        return True

    def head(self, path, max_bytes=65536):
        return self.files[path][:max_bytes]

    def rm(self, *args, **kwargs):
        self.rm_called = True
        path = str(args[0]) if args else str(kwargs.get("path", ""))
        # The generator's publication staging area (/_staging/<run_id>) is
        # its own temp data: cleaning stale staging on retry is not
        # deleting generated event data, so it is allowed. Any other
        # delete is still forbidden: a daily run must never delete
        # previously ingested event files.
        if "/_staging/" in path:
            prefix = path.rstrip("/") + "/"
            recursive = args[1] if len(args) > 1 else kwargs.get("recurse", False)
            if not recursive and path in self.dirs and (
                any(p.startswith(prefix) for p in self.files)
                or any(d.startswith(prefix) for d in self.dirs)
            ):
                return False
            for p in [p for p in self.files if p == path or p.startswith(prefix)]:
                del self.files[p]
            self.dirs = {d for d in self.dirs if d != path and not d.startswith(prefix)}
            return True
        raise AssertionError("Generated data must never be deleted by a daily run")

    def mv(self, src, dst):
        # Publish: move a staged batch file into its event directory.
        if src not in self.files:
            raise FileNotFoundError(src)
        if dst in self.files:
            raise FileExistsError(dst)
        self.files[dst] = self.files.pop(src)
        return True


class FakeTaskValues:
    def __init__(self):
        self.values = {}

    def set(self, key, value):
        self.values[key] = value
        return True


class FakeDbutils:
    def __init__(self, values, fs=None):
        self.widgets = FakeWidgets(values)
        self.fs = fs or FakeFs()
        self.jobs = types.SimpleNamespace(taskValues=FakeTaskValues())


class FakeSparkResult:
    def first(self):
        return {"c": "workspace"}


class FakeSparkCatalog:
    """Minimal catalog stub: the gold AI category table and the ML
    predictions table already exist, so the quota-guarded ai_classify
    CREATE TABLE branch and the prediction-dependent view branches run."""

    def __init__(self, existing=None):
        if existing is None:
            existing = {
                "workspace.careflow360_gold.chief_complaint_categories",
                "workspace.careflow360_gold.triage_predictions",
            }
        self.existing = set(existing)

    def tableExists(self, name):
        return name in self.existing


class FakeSpark:
    def __init__(self, catalog=None):
        self.statements = []
        self.catalog = catalog or FakeSparkCatalog()

    def sql(self, statement):
        self.statements.append(statement)
        return FakeSparkResult()


def execute_code(path, spark, dbutils):
    code = path.read_text(encoding="utf-8")
    namespace = {"spark": spark, "dbutils": dbutils}
    with contextlib.redirect_stdout(io.StringIO()):
        exec(compile(code, str(path), "exec"), namespace)
    return namespace


def event_rows(fs, stream):
    rows = []
    for path, payload in fs.files.items():
        if f"/events/{stream}/" in path:
            rows.extend(json.loads(line) for line in payload.splitlines() if line.strip())
    return rows


class GeneratorOutputTests(unittest.TestCase):
    def settings(self, run_id, reset="false", n="50", batches="2"):
        return {
            "catalog": "workspace", "schema": "careflow360", "volume": "landing",
            "num_patients": n, "num_batches": batches, "reset_events": reset,
            "seconds_between_batches": "0", "run_id": run_id,
        }

    def test_malformed_resource_identifiers_and_reset_flag_fail_before_changes(self):
        for fields in ({"volume":"landing-padded"}, {"schema":"9careflow"}, {"catalog":"workspace\n"},
                       {"reset_events":"maybe"}):
            with self.subTest(fields=fields):
                spark, fs = FakeSpark(), FakeFs()
                with self.assertRaises(ValueError):
                    execute_code(GENERATOR, spark, FakeDbutils({**self.settings("preflight"),**fields}, fs))
                self.assertFalse(fs.files)
                self.assertFalse(any("CREATE " in statement for statement in spark.statements))

    def test_generated_records_and_append(self):
        fs = FakeFs()
        for run_id in ("smoke01", "smoke02"):
            job = FakeDbutils(self.settings(run_id), fs)
            execute_code(GENERATOR, FakeSpark(), job)
            self.assertEqual(job.jobs.taskValues.values["run_id"], run_id)
            self.assertEqual(job.jobs.taskValues.values["num_patients"], 50)

        triage = event_rows(fs, "triage")
        vitals = event_rows(fs, "vitals")
        adt = event_rows(fs, "adt")
        chief = event_rows(fs, "chief_complaints")
        self.assertEqual(len(triage), 100)
        self.assertEqual(len(chief), 100)
        self.assertGreaterEqual(len(vitals), 300)
        self.assertGreaterEqual(len(adt), 100)
        self.assertEqual(len({r["patient_id"] for r in triage}), 100)
        self.assertEqual(len({r["event_id"] for r in triage}), len(triage))
        self.assertEqual(len({r["event_id"] for r in vitals}), len(vitals))
        self.assertEqual(len({r["event_id"] for r in adt}), len(adt))
        self.assertEqual({r["event_type"] for r in adt} - {"A01_ADMIT", "A02_TRANSFER", "A03_DISCHARGE"}, set())
        self.assertTrue(all(1 <= r["triage_acuity"] <= 5 for r in triage))
        self.assertTrue(all(75 <= r["spo2"] <= 100 for r in vitals))
        self.assertTrue(all(0 < r["age"] <= 120 for r in triage))
        self.assertTrue(all(r["source"] == "careflow360_synthetic" for r in triage))
        future_tolerance = datetime.now(timezone.utc).timestamp() + 60
        for collection in (triage, vitals, adt, chief):
            self.assertTrue(all(datetime.fromisoformat(r["event_ts"].replace("Z", "+00:00")).timestamp() <= future_tolerance for r in collection))
        manifests = [k for k in fs.files if "/manifests/" in k]
        self.assertEqual(len(manifests), 2)
        for path in manifests:
            manifest = json.loads(fs.files[path])
            self.assertEqual(manifest["num_patients"], 50)
            self.assertEqual(manifest["rows"]["triage"], 50)
            self.assertEqual(manifest["rows"]["chief_complaints"], 50)
            self.assertIn("Not clinically validated", manifest["disclaimer"])

    def test_committed_retry_restores_task_values_without_writes(self):
        fs = FakeFs()
        execute_code(GENERATOR, FakeSpark(), FakeDbutils(self.settings("same01"), fs))
        before = dict(fs.files)
        retry = FakeDbutils(self.settings("same01", n="60"), fs)
        execute_code(GENERATOR, FakeSpark(), retry)
        self.assertEqual(retry.jobs.taskValues.values, {"run_id": "same01", "num_patients": 50})
        self.assertEqual(before, fs.files)

    def test_interrupted_publish_resumes_original_inventory(self):
        class InterruptedFs(FakeFs):
            moves = 0
            def mv(self, src, dst):
                self.moves += 1
                if self.moves == 2:
                    return False
                return super().mv(src, dst)

        fs = InterruptedFs()
        original = FakeDbutils(self.settings("resume01"), fs)
        with self.assertRaisesRegex(IOError, "Could not publish"):
            execute_code(GENERATOR, FakeSpark(), original)
        self.assertEqual(original.jobs.taskValues.values, {})
        published = {path: payload for path, payload in fs.files.items() if "/events/" in path}
        self.assertEqual(len(published), 1)
        with self.assertRaisesRegex(ValueError, "must be repaired"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(self.settings("another-run"), fs))
        retry = FakeDbutils(self.settings("resume01", n="70"), fs)
        execute_code(GENERATOR, FakeSpark(), retry)
        self.assertEqual(retry.jobs.taskValues.values["num_patients"], 50)
        self.assertEqual(fs.moves, 9)
        for path, payload in published.items():
            self.assertEqual(fs.files[path], payload)
        self.assertEqual(len(event_rows(fs, "triage")), 50)
        self.assertTrue(any("/manifests/resume01.json" in path for path in fs.files))

    def test_manifest_commit_failure_reuses_fully_published_files(self):
        class InterruptedFs(FakeFs):
            fail_next_commit = True

            def put(self, path, content, overwrite=False):
                if self.fail_next_commit and "/manifests/" in path:
                    self.fail_next_commit = False
                    return False
                return super().put(path, content, overwrite)

        fs = InterruptedFs()
        settings = self.settings("commit-retry")
        with self.assertRaisesRegex(IOError, "Could not commit"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        published = {path: payload for path, payload in fs.files.items() if "/events/" in path}
        self.assertEqual(len(published), 8)
        retry = FakeDbutils(settings, fs)
        execute_code(GENERATOR, FakeSpark(), retry)
        self.assertEqual(retry.jobs.taskValues.values["num_patients"], 50)
        self.assertEqual(published, {path: payload for path, payload in fs.files.items()
                                     if "/events/" in path})

    def test_interrupted_publish_refuses_changed_batch(self):
        class InterruptedFs(FakeFs):
            def mv(self, src, dst):
                return False

        fs = InterruptedFs()
        settings = self.settings("resume02")
        with self.assertRaisesRegex(IOError, "Could not publish"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        batch = next(path for path in fs.files if path.endswith("_0000.json"))
        fs.files[batch] += "tampered"
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        self.assertFalse(any("/events/" in path for path in fs.files))

    def test_committed_staging_cleanup_requires_all_published_digests(self):
        class CrashAfterCommit(FakeFs):
            def rm(self, path, recursive=False):
                if any("/manifests/" in key for key in self.files) and not getattr(self, "crashed", False):
                    self.crashed = True
                    raise IOError("cleanup interruption")
                return super().rm(path, recursive)

        fs = CrashAfterCommit()
        settings = self.settings("staging-proof")
        with self.assertRaisesRegex(IOError, "cleanup interruption"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        staged = {name: content for name, content in fs.files.items() if "/_staging/" in name}
        self.assertTrue(staged)
        published = next(name for name in fs.files if "/events/" in name)
        original = fs.files[published]
        fs.files[published] = original + "damaged"
        with self.assertRaisesRegex(ValueError, "Committed batch digest differs"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        self.assertEqual({name: fs.files[name] for name in staged}, staged)
        fs.files[published] = original
        restored = FakeDbutils(settings, fs)
        execute_code(GENERATOR, FakeSpark(), restored)
        self.assertFalse(any(name in fs.files for name in staged))
        self.assertEqual(restored.jobs.taskValues.values["run_id"], "staging-proof")

    def test_scheduled_cleanup_preserves_unrecognized_files_after_commit_and_on_retry(self):
        class UnexpectedStaging(FakeFs):
            def put(self, path, content, overwrite=False):
                result = super().put(path, content, overwrite)
                if "/manifests/" in path:
                    self.put(f"{stage}/notes.txt", "unrecognized evidence")
                return result

        fs = UnexpectedStaging()
        settings = self.settings("unknown-staging")
        stage = "/Volumes/workspace/careflow360/landing/_staging/unknown-staging"
        note = f"{stage}/notes.txt"
        for _ in range(2):
            with self.assertRaisesRegex(ValueError, "Unrecognized staged entries"):
                execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
            self.assertEqual(fs.files[note], "unrecognized evidence")
            self.assertIn(f"{stage}/prepared.json", fs.files)
            self.assertEqual(len(event_rows(fs, "triage")), 50)

    def test_committed_cleanup_never_recursively_deletes_a_racing_file(self):
        class NewFileDuringCleanup(FakeFs):
            def rm(self, path, recursive=False):
                if path == stage and any("/manifests/" in name for name in self.files):
                    self.put(f"{stage}/notes.txt", "late evidence")
                return super().rm(path, recursive)

        fs = NewFileDuringCleanup()
        settings = self.settings("cleanup-race")
        stage = "/Volumes/workspace/careflow360/landing/_staging/cleanup-race"
        job = FakeDbutils(settings, fs)
        execute_code(GENERATOR, FakeSpark(), job)
        self.assertEqual(fs.files[f"{stage}/notes.txt"], "late evidence")
        self.assertEqual(job.jobs.taskValues.values["num_patients"], 50)

    def test_unprepared_retry_preserves_unrecognized_staging(self):
        fs = FakeFs()
        settings = self.settings("unprepared-staging")
        volume = "/Volumes/workspace/careflow360/landing"
        stage = f"{volume}/_staging/unprepared-staging"
        fs.mkdirs(f"{volume}/_staging")
        fs.mkdirs(stage)
        fs.mkdirs(f"{stage}/adt")
        fs.put(f"{stage}/adt/notes.txt", "unrecognized evidence")
        before = dict(fs.files)
        with self.assertRaisesRegex(ValueError, "Unrecognized staged batches"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        self.assertEqual(fs.files, before)

    def test_committed_cleanup_preserves_staged_copy_with_wrong_digest(self):
        class MismatchedStagedCopy(FakeFs):
            def put(self, path, content, overwrite=False):
                result = super().put(path, content, overwrite)
                if "/manifests/" in path:
                    self.put(copy, "corrupt staged payload")
                return result

        fs = MismatchedStagedCopy()
        settings = self.settings("staging-digest")
        stage = "/Volumes/workspace/careflow360/landing/_staging/staging-digest"
        copy = f"{stage}/adt/batch_staging-digest_0000.json"
        with self.assertRaisesRegex(ValueError, "Staged batch digest differs"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        self.assertEqual(fs.files[copy], "corrupt staged payload")
        self.assertIn(f"{stage}/prepared.json", fs.files)
        self.assertEqual(len(event_rows(fs, "triage")), 50)

    def test_cleanup_only_prunes_one_verified_run_and_skips_publication(self):
        class InterruptedCleanupFs(FakeFs):
            preserve_staging = True

            def rm(self, path, recursive=False):
                if self.preserve_staging and any("/manifests/" in name for name in self.files):
                    raise IOError("cleanup interruption")
                return super().rm(path, recursive)

        class NoSqlWrites(FakeSpark):
            def sql(self, statement):
                if statement != "SELECT current_catalog() AS c":
                    raise AssertionError(f"Unexpected SQL in cleanup-only mode: {statement}")
                return super().sql(statement)

        fs = InterruptedCleanupFs()
        root = "/Volumes/workspace/careflow360/landing"
        fs.mkdirs(root)
        settings = self.settings("orphan")
        with self.assertRaisesRegex(IOError, "cleanup interruption"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        fs.preserve_staging = False
        orphan = f"{root}/_staging/orphan/"
        unrelated = f"{root}/_staging/unrelated"
        fs.mkdirs(unrelated)
        fs.put(f"{unrelated}/prepared.json", "untouched")
        cleanup = FakeDbutils({**settings, "cleanup_committed_staging_only": "true"}, fs)
        before = dict(fs.files)
        staged = {name for name in before if name.startswith(orphan)}
        self.assertTrue(staged)
        committed = f"{root}/manifests/orphan.json"
        evidence = fs.files.pop(committed)
        with self.assertRaises(KeyError):
            execute_code(GENERATOR, NoSqlWrites(), cleanup)
        fs.files[committed] = evidence
        landing = next(name for name in before if "/events/" in name)
        fs.files[landing] += "damaged"
        with self.assertRaisesRegex(ValueError, "Committed batch digest differs"):
            execute_code(GENERATOR, NoSqlWrites(), cleanup)
        self.assertTrue(staged <= fs.files.keys())
        fs.files[landing] = before[landing]
        unknown = orphan + "notes.txt"
        fs.put(unknown, "unrecognized")
        with self.assertRaisesRegex(ValueError, "Unrecognized staged entries"):
            execute_code(GENERATOR, NoSqlWrites(), cleanup)
        self.assertEqual(fs.files[unknown], "unrecognized")
        del fs.files[unknown]
        for _ in range(2):
            execute_code(GENERATOR, NoSqlWrites(), cleanup)
            self.assertEqual(fs.files, {name: data for name, data in before.items() if name not in staged})
            self.assertEqual(cleanup.jobs.taskValues.values, {})
        with self.assertRaisesRegex(ValueError, "explicit existing run_id"):
            execute_code(GENERATOR, NoSqlWrites(), FakeDbutils(
                {"cleanup_committed_staging_only": "true"}, fs))

    def test_pending_files_block_publication_before_staging(self):
        fs = FakeFs()
        settings = {**self.settings("guarded", batches="2"), "max_files_per_stream_update": "2"}
        source = "/Volumes/workspace/careflow360/landing/events/adt"
        fs.mkdirs(source)
        fs.put(f"{source}/waiting.json", "{}\n")
        before = dict(fs.files)
        with self.assertRaisesRegex(RuntimeError, r"adt: 1 pending \+ 2 planned > 2"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        self.assertEqual(fs.files, before)

    def test_recovery_counts_published_files_only_once_at_exact_cap(self):
        class InterruptSecondMove(FakeFs):
            moves = 0

            def mv(self, source, destination):
                self.moves += 1
                if self.moves == 2:
                    return False
                return super().mv(source, destination)

        fs = InterruptSecondMove()
        settings = {**self.settings("limit-retry", batches="2"), "max_files_per_stream_update": "2"}
        with self.assertRaisesRegex(IOError, "Could not publish"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, fs))
        task = FakeDbutils(settings, fs)
        execute_code(GENERATOR, FakeSpark(), task)
        self.assertEqual(task.jobs.taskValues.values["run_id"], "limit-retry")

    def test_partial_run_files_cannot_be_overwritten(self):
        fs = FakeFs()
        base = "/Volumes/workspace/careflow360/landing/events/triage"
        fs.mkdirs(base)
        saved = f"{base}/batch_partial01_0000.json"
        fs.put(saved, '{"event_id":"existing"}\\n', False)
        with self.assertRaisesRegex(ValueError, "Partial run"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(self.settings("partial01"), fs))
        self.assertEqual(fs.files[saved], '{"event_id":"existing"}\\n')

    def test_false_filesystem_results_do_not_report_success(self):
        class FailingFs(FakeFs):
            def __init__(self, failure):
                super().__init__()
                self.failure = failure

            def put(self, path, content, overwrite=False):
                if ((self.failure == "stage" and "/_staging/" in path)
                        or (self.failure == "manifest" and "/manifests/" in path)):
                    return False
                return super().put(path, content, overwrite)

            def mv(self, src, dst):
                if self.failure == "publish":
                    return False
                return super().mv(src, dst)

        for failure, message in (("stage", "stage batch"), ("publish", "publish"),
                                 ("manifest", "commit manifest")):
            with self.subTest(failure=failure):
                fs = FailingFs(failure)
                job = FakeDbutils(self.settings("fs-failure"), fs)
                with self.assertRaisesRegex(IOError, message):
                    execute_code(GENERATOR, FakeSpark(), job)
                self.assertEqual(job.jobs.taskValues.values, {})
                self.assertFalse(any("/manifests/" in path for path in fs.files))
                if failure == "publish":
                    self.assertTrue(any("/_staging/" in path for path in fs.files))

    def test_successful_move_with_corrupted_payload_cannot_commit(self):
        class CorruptMove(FakeFs):
            def mv(self, src, dst):
                result = super().mv(src, dst)
                if result:
                    self.files[dst] += "corrupted fixture"
                return result
        fs = CorruptMove()
        job = FakeDbutils(self.settings("corrupt-move"), fs)
        with self.assertRaisesRegex(ValueError, "Published batch digest mismatch"):
            execute_code(GENERATOR, FakeSpark(), job)
        self.assertFalse(any("/manifests/" in name for name in fs.files))
        self.assertEqual(job.jobs.taskValues.values, {})

    def test_larger_microbatch_replay_never_future_dates_events(self):
        fs = FakeFs()
        execute_code(GENERATOR, FakeSpark(),
                     FakeDbutils(self.settings("large01", n="1200", batches="20"), fs))
        triage = event_rows(fs, "triage")
        adt = event_rows(fs, "adt")
        self.assertEqual(len(triage), 1200)
        self.assertEqual(len({r["patient_id"] for r in triage}), 1200)
        self.assertTrue(all(datetime.fromisoformat(r["event_ts"].replace("Z", "+00:00"))
                            <= datetime.now(timezone.utc) for r in adt))


    def test_destructive_reset_is_rejected(self):
        fs = FakeFs()
        with self.assertRaisesRegex(ValueError, "disabled"):
            execute_code(GENERATOR, FakeSpark(), FakeDbutils(self.settings("reset01", reset="true"), fs))
        self.assertFalse(fs.rm_called)
        self.assertEqual(fs.files, {})


class ViewOutputTests(unittest.TestCase):
    def test_presentation_views_target_expected_tables(self):
        spark = FakeSpark()
        values = {"catalog": "workspace", "pipeline_schema": "careflow360",
                  "bronze_schema": "careflow360_bronze",
                  "silver_schema": "careflow360_silver",
                  "gold_schema": "careflow360_gold"}
        execute_code(VIEWS, spark, FakeDbutils(values))
        statements = [x for x in spark.statements
                      if x.lstrip().startswith(("CREATE OR REPLACE VIEW ", "CREATE VIEW ", "ALTER VIEW "))]
        self.assertEqual(len(statements), 20)
        self.assertEqual(len(set(statements)), 20)
        self.assertTrue(any("careflow360_gold.triage_model_quality" in sql
                            for sql in statements))
        quality_view = next(sql for sql in statements if "triage_model_quality" in sql)
        # Encounter-grain join: predictions must match training rows on BOTH
        # keys. Joining on encounter_id alone fans out patients who have
        # several encounters in triage_training.
        self.assertIn(
            "ON p.patient_id = t.patient_id AND p.encounter_id = t.encounter_id",
            quality_view,
        )
        self.assertTrue(any("careflow360_gold.triage_predictions_current" in sql
                            for sql in statements))
        journey = next(sql for sql in statements if "encounter_journeys AS" in sql)
        self.assertIn("journey_rank <= 100", journey)
        self.assertIn("count(*) > 100 AS journey_truncated", journey)
        self.assertIn("count_if(event_type='A02_TRANSFER') AS transfers", journey)
        # The ai_classify category table already exists: its guarded
        # CREATE TABLE branch must not run (Free Edition AI quota safety).
        self.assertFalse(any("CREATE TABLE" in x and "chief_complaint_categories" in x for x in spark.statements))
        self.assertTrue(any("careflow360_gold.patient_360" in sql and
                            "careflow360.gold_patient_360" in sql for sql in statements))
        self.assertTrue(any("careflow360_gold.triage_training" in sql and
                            "careflow360.gold_triage_training" in sql for sql in statements))
        self.assertTrue(any("careflow360_silver.patient_location_history" in sql
                            for sql in statements))

    def test_existing_location_history_view_is_altered_in_place(self):
        view = "workspace.careflow360_silver.patient_location_history"
        catalog = FakeSparkCatalog()
        catalog.existing.add(view)
        spark = FakeSpark(catalog)
        execute_code(VIEWS, spark, FakeDbutils({}))
        statements = [statement for statement in spark.statements if view in statement]
        self.assertEqual(len(statements), 1)
        self.assertTrue(statements[0].startswith(f"ALTER VIEW {view} AS"))
        self.assertIn("FROM workspace.careflow360.silver_adt", statements[0])
        self.assertIn("lead(event_ts)", statements[0])
        self.assertIn("WHEN 'A03_DISCHARGE' THEN 3", statements[0])

    def test_first_install_defers_prediction_dependent_views(self):
        # Fresh install: the ML task has not written triage_predictions yet,
        # so the prediction-dependent views must be deferred, not fail the
        # whole views task.
        spark = FakeSpark(FakeSparkCatalog(
            existing={"workspace.careflow360_gold.chief_complaint_categories"}))
        values = {"catalog": "workspace", "pipeline_schema": "careflow360",
                  "bronze_schema": "careflow360_bronze",
                  "silver_schema": "careflow360_silver",
                  "gold_schema": "careflow360_gold"}
        # Must not raise: the prediction-dependent views are deferred instead
        # of failing the whole views task on a fresh install.
        execute_code(VIEWS, spark, FakeDbutils(values))
        statements = [x for x in spark.statements
                      if x.lstrip().startswith(("CREATE OR REPLACE VIEW ", "CREATE VIEW ", "ALTER VIEW "))]
        self.assertEqual(len(statements), 18)
        self.assertFalse(any("triage_model_quality" in sql for sql in statements))
        self.assertFalse(any("triage_predictions_current" in sql for sql in statements))

    def test_invalid_sql_identifier_rejected(self):
        bad = FakeDbutils({"catalog": "workspace;DROP", "pipeline_schema": "careflow360"})
        with self.assertRaisesRegex(ValueError, "Unsafe"):
            execute_code(VIEWS, FakeSpark(), bad)


class PolicyOutputTests(unittest.TestCase):
    def test_policy_table_contains_only_synthetic_demo_documents(self):
        class Frame:
            def __init__(self, rows, columns):
                self.rows = list(rows)
                self.columns = columns
                self.dtypes = [(column, "string") for column in columns]

            def count(self):
                return len(self.rows)

            def limit(self, size):
                return Frame(self.rows[:size], self.columns)

            def select(self, *columns):
                return self

            def exceptAll(self, other):
                return Frame([row for row in self.rows if row not in other.rows], self.columns)

            def isEmpty(self):
                return not self.rows

            def alias(self, _):
                return self

            def createOrReplaceTempView(self, _):
                pass

        class PolicySpark(FakeSpark):
            def __init__(self):
                super().__init__()
                self.catalog = types.SimpleNamespace(tableExists=lambda _: False, dropTempView=lambda _: None)
                self.stored = []

            def createDataFrame(self, rows, columns):
                self.frame = Frame(rows, columns)
                return self.frame

            def table(self, name):
                return Frame(self.stored, self.frame.columns)

            def sql(self, statement):
                self.statements.append(statement)
                if statement.startswith("SELECT current_catalog"):
                    result = {"c": "workspace"}
                elif statement.startswith("DESCRIBE DETAIL"):
                    result = {"format": "delta"}
                elif statement.startswith("SHOW TBLPROPERTIES"):
                    result = {"value": "true"}
                else:
                    result = None
                return types.SimpleNamespace(first=lambda: result)

        class DeltaTable:
            @classmethod
            def forName(cls, spark, name):
                return cls(spark, name)

            def __init__(self, spark, name):
                self.spark, self.name = spark, name

            def alias(self, _):
                return self

            def merge(self, incoming, _):
                self.incoming = incoming
                return self

            def whenMatchedUpdateAll(self, condition):
                return self

            def whenNotMatchedInsertAll(self):
                return self

            def execute(self):
                self.spark.saved_table = self.name
                self.spark.stored = self.incoming.rows

        def initialize(spark, dbutils):
            delta = types.ModuleType("delta")
            delta_tables = types.ModuleType("delta.tables")
            delta_tables.DeltaTable = DeltaTable
            with patch.dict(sys.modules, {"delta": delta, "delta.tables": delta_tables}):
                execute_code(POLICY, spark, dbutils)

        spark = PolicySpark()
        dbutils = FakeDbutils({"catalog": "workspace", "schema": "careflow360_gold"})
        initialize(spark, dbutils)
        frame = spark.frame
        self.assertEqual(spark.saved_table, "workspace.careflow360_gold.policy_chunks")
        self.assertEqual(frame.rows, spark.stored)
        self.assertTrue(any("CREATE TABLE IF NOT EXISTS workspace.careflow360_gold.policy_chunks" in query
                            and "TBLPROPERTIES (delta.enableChangeDataFeed = true)" in query
                            for query in spark.statements))
        self.assertGreaterEqual(frame.count(), 6)
        self.assertEqual(len(frame.rows), len({r[0] for r in frame.rows}))
        self.assertEqual({r[4] for r in frame.rows}, {"synthetic_demo_policy"})
        self.assertTrue(all(r[3].strip() for r in frame.rows))
        self.assertTrue(any("delta.enableChangeDataFeed" in query for query in spark.statements))
        # The standalone unified-schema quickstart must retain its legacy name.
        unified = PolicySpark()
        initialize(unified, FakeDbutils({
            "catalog": "workspace", "schema": "careflow360_dev"
        }))
        self.assertEqual(unified.saved_table, "workspace.careflow360_dev.gold_policy_chunks")
        # An explicit override must work for arbitrary presentation schema names.
        custom = PolicySpark()
        initialize(custom, FakeDbutils({
            "catalog": "workspace", "schema": "my_presentation",
            "policy_table_name": "policy_chunks"
        }))
        self.assertEqual(custom.saved_table, "workspace.my_presentation.policy_chunks")
        with self.assertRaisesRegex(ValueError, "Unsafe policy_table_name"):
            initialize(PolicySpark(), FakeDbutils({
                "catalog": "workspace", "schema": "careflow360_gold",
                "policy_table_name": "bad;DROP"
            }))


class OptionalExtensionContractTests(unittest.TestCase):
    def test_streamlit_app_uses_actual_gold_views(self):
        ext = ROOT / "extensions"
        bundle = yaml.safe_load((ext / "app" / "databricks.yml").read_text(encoding="utf-8"))
        self.assertEqual(bundle["variables"]["schema"]["default"], "careflow360_gold")
        self.assertEqual(bundle["variables"]["table_prefix"]["default"], "")
        path = ext / "app" / "resources" / "app.yml"
        text = path.read_text(encoding="utf-8")
        self.assertIn("${var.table_prefix}patient_360", text)
        self.assertNotIn("${var.schema}.gold_patient_360", text)

    def test_dashboard_sql_pack_is_aggregate_only(self):
        sql = (ROOT / "sql/dashboard_queries.sql").read_text(encoding="utf-8")
        self.assertIn("ORDER BY snapshot_ts DESC", sql)
        self.assertNotIn("SELECT patient_id", sql)
        self.assertIn("GROUP BY DATE_TRUNC('HOUR', event_ts), source", sql)


class BundleContractTests(unittest.TestCase):
    def test_dab_dependencies_paths_and_daily_schedule(self):
        cfg = yaml.safe_load((ROOT / "resources/03_jobs.yml").read_text(encoding="utf-8"))
        job = cfg["resources"]["jobs"]["careflow360_job"]
        self.assertEqual(job["schedule"]["quartz_cron_expression"], "0 0 2 * * ?")
        self.assertEqual(job["schedule"]["timezone_id"], "UTC")
        self.assertEqual(job["schedule"]["pause_status"], "UNPAUSED")
        self.assertEqual(job["max_concurrent_runs"], 1)
        tasks = job["tasks"]
        self.assertEqual(len(tasks), 7)
        by_key = {t["task_key"]: t for t in tasks}
        self.assertEqual(len(by_key), len(tasks))
        self.assertEqual(set(by_key), {
            "generate_sample_events", "refresh_lakehouse", "create_presentation_views",
            "create_policy_docs", "train_triage_model", "validate_project",
            "maintenance",
        })
        for key, task in by_key.items():
            for dep in task.get("depends_on", []):
                self.assertIn(dep["task_key"], by_key)
                self.assertNotEqual(dep["task_key"], key)
            if "notebook_task" in task:
                path = (ROOT / "resources" / task["notebook_task"]["notebook_path"]).resolve()
                self.assertTrue(path.is_file(), f"Notebook missing for {key}: {path}")
            if "pipeline_task" in task:
                self.assertEqual(task["pipeline_task"].get("full_refresh"), False)
        policy_params = by_key["create_policy_docs"]["notebook_task"]["base_parameters"]
        self.assertEqual(policy_params["policy_table_name"], "policy_chunks")
        params = by_key["generate_sample_events"]["notebook_task"]["base_parameters"]
        self.assertEqual(params["reset_events"], "false")
        self.assertEqual(params["num_patients"], "random")

    def test_pipeline_glob_and_source_paths(self):
        cfg = yaml.safe_load((ROOT / "resources/02_pipeline.yml").read_text(encoding="utf-8"))
        pipeline = cfg["resources"]["pipelines"]["hospital_pipeline"]
        self.assertTrue(pipeline["serverless"])
        self.assertFalse(pipeline["continuous"])
        self.assertEqual(pipeline["channel"], "CURRENT")
        self.assertTrue(all((ROOT / "src/pipelines" / f).is_file()
                            for f in ["01_bronze.py", "02_silver.py", "03_gold.py"]))

class BedConflictAggregateTests(unittest.TestCase):
    def test_conflict_summary_preserves_legacy_and_new_era_policy_without_collecting_ids(self):
        import ast
        import re
        import sqlite3
        from types import SimpleNamespace
        source = (ROOT / "src/notebooks/06_validate.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        node = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                    and node.name == "bed_conflict_summary")
        scope = {"re": re}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "<beds>", "exec"), scope)
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.create_function("regexp", 2, lambda pattern, bed: re.search(pattern, bed) is not None)
            db.execute("CREATE TABLE patient(patient_id TEXT,current_department TEXT,current_bed_id TEXT,is_currently_admitted BOOLEAN)")
            db.executemany("INSERT INTO patient VALUES(?,?,?,?)", [
                ("P001", "ED", "1", 1), ("P002", "ED", "1", 1),
                ("Prun-1", "ED", "2", 1), ("P003", "ED", "2", 1),
                ("Prun-2", "ED", "3", 0), ("P004", "ED", "3", 1),
                ("Prun-3", "Emergency", "ED-005", 1), ("P005", "ICU", "ED-005", 1),
                ("P006", "Emergency", "1", 1),
            ])
            def sql(query):
                self.assertNotIn("collect_set", query)
                adapted = query.replace("workspace.gold.patient", "patient").replace(" RLIKE ", " REGEXP ")
                return SimpleNamespace(first=lambda: db.execute(adapted).fetchone())
            result = scope["bed_conflict_summary"](SimpleNamespace(sql=sql), "workspace.gold.patient")
            self.assertEqual(tuple(result), (2, 1, 2))

if __name__ == "__main__":
    unittest.main(verbosity=2)
