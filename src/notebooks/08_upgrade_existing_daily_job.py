# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # One-time CareFlow360 existing-job upgrade
# MAGIC Pull GitHub main into this Databricks Git folder first. This notebook
# MAGIC defaults to DRY RUN. It never creates a second job or pipeline.
# MAGIC No full refresh, data deletion, checkpoint reset, or real patient data.
# MAGIC Legacy Workspace-source jobs only: the adopted Git-source `ci` job must
# MAGIC use the bound bundle runbook. Supply the reviewed Git model blob SHA-256
# MAGIC in `model_code_revision`; exported model bytes must match it exactly.

# COMMAND ----------

import base64
import copy
import hashlib
import json
import posixpath
import re
from itertools import islice
import uuid
from datetime import datetime, timezone
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs, workspace

JOB_ID = 484367296292508
PIPELINE_ID = "dde7c33b-8715-4666-8f6b-ad2af0848966"
JOB_NAME = "CareFlow360 Daily Incremental Pipeline"
CRON = "0 0 2 * * ?"
SCHEMA = "careflow360"
GOLD = "careflow360_gold"

def make_plan(tasks, paths, model_code_revision):
    """Preserve existing 4 task settings, add policy + per-run validation + maintenance."""
    if (not isinstance(model_code_revision, str)
            or not re.fullmatch(r"[0-9a-f]{64}", model_code_revision)
            or model_code_revision == "0" * 64):
        raise ValueError("The reviewed Git model blob SHA-256 is required")
    original = {t["task_key"]: copy.deepcopy(t) for t in tasks}
    four = {"generate_daily_patients", "refresh_pipeline",
            "create_presentation_views", "train_ml_model"}
    six = four | {"create_policy_docs", "validate_project"}
    seven = six | {"maintenance"}
    if len(original) != len(tasks) or set(original) not in (four, six, seven):
        raise RuntimeError(f"Unexpected live task keys: {sorted(original)}")
    generator = original["generate_daily_patients"]
    pipeline = original["refresh_pipeline"]
    views = original["create_presentation_views"]
    model = original["train_ml_model"]
    if any("notebook_task" not in t for t in (generator, views, model)):
        raise RuntimeError("Expected notebook tasks are missing")
    if pipeline.get("pipeline_task", {}).get("pipeline_id") != PIPELINE_ID:
        raise RuntimeError("Unexpected pipeline ID; refusing to patch job")
    if pipeline.get("depends_on") != [{"task_key": "generate_daily_patients"}]:
        raise RuntimeError("Unexpected pipeline task dependencies")

    def notebook(task, filename, params):
        task["notebook_task"] = {
            "notebook_path": paths[filename], "source": "WORKSPACE",
            "base_parameters": params,
        }

    notebook(generator, "01_generate_sample_data.py", {
        "catalog": "workspace", "schema": SCHEMA, "volume": "landing",
        "num_patients": "random", "num_batches": "5",
        "run_id": "{{job.run_id}}", "reset_events": "false",
        "seconds_between_batches": "0",
    })
    pipeline["pipeline_task"]["full_refresh"] = False
    notebook(views, "03_create_views.py", {
        "catalog": "workspace", "pipeline_schema": SCHEMA,
        "bronze_schema": "careflow360_bronze",
        "silver_schema": "careflow360_silver",
        "gold_schema": GOLD,
    })
    old_parameters = model["notebook_task"].get("base_parameters") or {}
    model_parameters = {
        "catalog": "workspace", "schema": GOLD,
        "pipeline_schema": SCHEMA,
        "model_code_revision": model_code_revision,
        "scoring_job_run_id": "{{job.run_id}}",
        "job_started_at_ms": "{{job.start_time.timestamp_ms}}",
        "replay_run_id": "{{tasks.generate_daily_patients.values.run_id}}",
        "model_name": old_parameters.get("model_name", "triage_acuity_model"),
        "max_local_rows": str(min(4000, int(old_parameters.get("max_local_rows", "4000")))),
    }
    if old_parameters.get("experiment_path"):
        model_parameters["experiment_path"] = old_parameters["experiment_path"]
    notebook(model, "04_train_triage_model.py", model_parameters)

    policy = original.get("create_policy_docs") or copy.deepcopy(views)
    policy["task_key"] = "create_policy_docs"
    policy["depends_on"] = [{"task_key": "create_presentation_views"}]
    notebook(policy, "05_create_policy_docs.py", {
        "catalog": "workspace", "schema": GOLD,
        "policy_table_name": "policy_chunks",
    })
    validate = original.get("validate_project") or copy.deepcopy(views)
    validate["task_key"] = "validate_project"
    validate["depends_on"] = [
        {"task_key": "create_policy_docs"},
        {"task_key": "train_ml_model"},
    ]
    notebook(validate, "06_validate.py", {
        "catalog": "workspace", "schema": SCHEMA, "landing_volume": "landing",
        "layout": "split",
        "bronze_schema": "careflow360_bronze",
        "silver_schema": "careflow360_silver",
        "gold_schema": GOLD, "max_snapshot_age_hours": "36",
        "expected_run_id": "{{tasks.generate_daily_patients.values.run_id}}",
        "expected_new_patients": "{{tasks.generate_daily_patients.values.num_patients}}",
        "allow_intake_backlog": "{{tasks.train_ml_model.values.intake_backlog}}",
    })
    maintenance = original.get("maintenance") or copy.deepcopy(views)
    maintenance["task_key"] = "maintenance"
    maintenance["depends_on"] = [{"task_key": "validate_project"}]
    maintenance["max_retries"] = 0
    notebook(maintenance, "10_maintenance.py", {
        "catalog": "workspace", "pipeline_schema": SCHEMA,
        "gold_schema": GOLD,
    })
    return [generator, pipeline, views, policy, model, validate, maintenance]


def check_job(settings):
    if settings.name != JOB_NAME or settings.git_source:
        raise RuntimeError("Wrong job name or Git-source mode; refusing to modify")
    if not settings.schedule:
        raise RuntimeError("Job has no existing schedule")
    schedule = settings.schedule.as_dict()
    if (schedule.get("quartz_cron_expression") != CRON
            or schedule.get("timezone_id") != "UTC"
            or schedule.get("pause_status") != "UNPAUSED"):
        raise RuntimeError(f"Unexpected/paused schedule: {schedule}")
    return schedule


def canonical_notebook_root(root):
    if not isinstance(root, str) or any(ord(c) < 32 or ord(c) == 127 for c in root):
        raise ValueError("Invalid notebook root")
    root = root.rstrip("/")
    if not root.startswith(("/Users/", "/Workspace/Users/", "/Shared/", "/Workspace/Shared/")):
        raise ValueError("notebook_root must be a Databricks Workspace Git folder path")
    if any(part in ("", ".", "..") for part in root.split("/")[1:]):
        raise ValueError("Noncanonical notebook root")
    if not root.endswith("/src/notebooks"):
        raise ValueError("Expected the reviewed src/notebooks directory")
    return root


def checked_notebooks(client, root, model_code_revision):
    expected = {
        "01_generate_sample_data.py": [
            'f"P{run_id}-{i:06d}"', 'dbutils.jobs.taskValues.set(key="run_id"',
            "dbutils.fs.put(path, payload, False)",
        ],
        "03_create_views.py": ["CREATE OR REPLACE VIEW", "triage_predictions_current"],
        "04_train_triage_model.py": [
            "insert_new_patient_predictions",
            "merge_prediction_rows",
            "WHEN NOT MATCHED THEN INSERT *",
            "intake_predictions_committed",
            "split_patient_holdout",
            "candidate_wins_same_holdout",
            "find_champion_version",
            'encounter_keys, "left_anti"',
        ],
        "05_create_policy_docs.py": [
            "policy_table_name", "upsert_policy_chunks", "whenNotMatchedInsertAll"
        ],
        "06_validate.py": [
            "verify_new_patient_inserts", "expected_new_patients",
            "expected_stream_counts_from_manifest", "landing_volume",
        ],
        "10_maintenance.py": [
            "RETAIN 168 HOURS", "MAINTAINED", "triage_predictions",
            "silver_patient_location_history",
        ],
    }
    resolved = {}
    for filename, markers in expected.items():
        matches = []
        for candidate in (root + "/" + filename[:-3], root + "/" + filename):
            try:
                status = client.workspace.get_status(path=candidate)
            except Exception as exc:
                if "RESOURCE_DOES_NOT_EXIST" in str(exc):
                    continue
                raise
            if str(status.object_type).split(".")[-1].upper() != "NOTEBOOK":
                continue
            response = client.workspace.export(
                path=candidate, format=workspace.ExportFormat.SOURCE
            )
            if not isinstance(response.content, str) or len(response.content) > 4_000_000:
                raise RuntimeError(f"Invalid or oversized notebook export: {candidate}")
            source_bytes = base64.b64decode(response.content, validate=True)
            source = source_bytes.decode("utf-8")
            if any(marker not in source for marker in markers):
                raise RuntimeError(f"Outdated notebook: {candidate}; pull GitHub main first")
            if (filename == "04_train_triage_model.py"
                    and hashlib.sha256(source_bytes).hexdigest() != model_code_revision):
                raise RuntimeError("Exported model source digest differs from the reviewed Git blob")
            matches.append(candidate)
        if len(matches) != 1:
            raise RuntimeError(f"Expected one executable notebook {filename} under {root}; found {len(matches)}")
        resolved[filename] = matches[0]
    return resolved


def pipeline_source_paths(spec, notebook_root):
    """Fail closed when the live pipeline does not use the pulled Git code."""
    expected = posixpath.normpath(posixpath.join(notebook_root, "..", "pipelines"))
    def normalize(path):
        if not isinstance(path, str) or any(ord(c) < 32 or ord(c) == 127 for c in path) or any(part in (".", "..") for part in path.split("/")):
            raise RuntimeError("Unsafe pipeline library path")
        if path.startswith("/Workspace/"):
            path = path[len("/Workspace"):]
        return posixpath.normpath(path)
    expected = normalize(expected)
    if not expected.startswith(("/Users/", "/Shared/")):
        raise RuntimeError(f"Unexpected Git pipeline source root: {expected}")
    if spec.catalog != "workspace" or (
        (spec.schema or spec.target) != SCHEMA
    ):
        raise RuntimeError("Live Lakeflow pipeline catalog/schema differs from the source bundle")
    if spec.continuous is True:
        raise RuntimeError("Live pipeline is continuous, not the expected triggered pipeline")
    sources = []
    for library in spec.libraries or []:
        d = library.as_dict()
        if not isinstance(d, dict) or len(d) != 1:
            raise RuntimeError("Ambiguous pipeline library")
        if "glob" in d:
            source = d["glob"].get("include")
        elif "file" in d:
            source = d["file"].get("path")
        elif "notebook" in d:
            source = d["notebook"].get("path")
        else:
            raise RuntimeError(f"Unknown pipeline library type: {list(d)}")
        if not source:
            raise RuntimeError("Empty Lakeflow pipeline library path")
        if not source.startswith("/"):
            if not spec.root_path:
                raise RuntimeError(f"Relative pipeline library without root_path: {source}")
            source = posixpath.join(spec.root_path, source)
        sources.append(normalize(source))
    if not sources:
        raise RuntimeError("Live pipeline declares no source libraries")
    outside = [p for p in sources if not p.startswith(expected + "/")]
    if outside:
        raise RuntimeError(
            "Pipeline libraries still reference a different folder. "
            f"Expected source files below {expected}; found {outside}. "
            "Update the EXISTING Lakeflow pipeline's source paths in Databricks "
            "before applying this job upgrade (do not create a new pipeline)."
        )
    if len(set(sources)) != len(sources):
        raise RuntimeError("Duplicate pipeline libraries")
    if sources != [expected + "/**"]:
        required = {"01_bronze", "02_silver", "03_gold"}
        allowed = {expected + "/" + name + suffix for name in required for suffix in ("", ".py")}
        found = {posixpath.basename(p).removesuffix(".py") for p in sources}
        if not required <= found:
            raise RuntimeError(f"Live pipeline is missing source files: {sorted(required - found)}")
        if len(sources) != len(required) or any(path not in allowed for path in sources):
            raise RuntimeError("Unexpected extra or nested pipeline source files")
    return sources


def verify_pipeline_sources(client, notebook_root):
    pipeline = client.pipelines.get(pipeline_id=PIPELINE_ID)
    if pipeline.spec is None:
        raise RuntimeError("Could not inspect the existing Lakeflow pipeline definition")
    return pipeline_source_paths(pipeline.spec, notebook_root)


def save_backup(client, settings):
    owner = client.current_user.me().user_name
    folder = f"/Users/{owner}/careflow360-job-backups"
    client.workspace.mkdirs(path=folder)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    filename = f"{folder}/{JOB_ID}-{ts}-{uuid.uuid4().hex[:8]}.json"
    data = base64.b64encode(json.dumps(
        settings.as_dict(), indent=2, default=str
    ).encode("utf-8")).decode("ascii")
    client.workspace.import_(
        path=filename, format=workspace.ImportFormat.RAW,
        content=data, overwrite=False
    )
    return filename

# COMMAND ----------

dbutils.widgets.text("notebook_root", "")
dbutils.widgets.text("model_code_revision", "")
dbutils.widgets.dropdown("apply_changes", "false", ["false", "true"])
dbutils.widgets.dropdown("verify_with_new_run", "false", ["false", "true"])
apply_changes = dbutils.widgets.get("apply_changes") == "true"
verify_now = dbutils.widgets.get("verify_with_new_run") == "true"
if verify_now and not apply_changes:
    raise ValueError("Set apply_changes=true to enable verify_with_new_run")
root = dbutils.widgets.get("notebook_root")
if not root:
    raise ValueError("Supply notebook_root explicitly; internal notebook context is not required.")
root = canonical_notebook_root(root)

client = WorkspaceClient()
current = client.jobs.get(job_id=JOB_ID)
if not current.settings or not current.settings.tasks:
    raise RuntimeError("Existing job settings could not be read")
schedule_before = check_job(current.settings)
# Never rewrite task definitions while another scheduled/manual run is active.
# This is read-only and keeps the updater safe around the 02:00 UTC trigger.
active_runs = list(islice(client.jobs.list_runs(job_id=JOB_ID, active_only=True, limit=1), 1))
if active_runs:
    raise RuntimeError(
        f"Existing job {JOB_ID} has an active run "
        f"({active_runs[0].run_id}); retry during a quiet window"
    )
if len(current.settings.tasks) not in (4, 6, 7):
    raise RuntimeError("Unexpected task count; review manually")
model_code_revision = dbutils.widgets.get("model_code_revision").strip()
paths = checked_notebooks(client, root, model_code_revision)
pipeline_paths = verify_pipeline_sources(client, root)
print("Verified live Lakeflow source libraries:", pipeline_paths)
plan = make_plan([task.as_dict() for task in current.settings.tasks], paths, model_code_revision)
print("Existing job:", JOB_ID, JOB_NAME)
print("Preserved cron:", schedule_before)
print("Preserved pipeline:", PIPELINE_ID)
print("Proposed tasks and notebook paths:")
for task in plan:
    print("  ", task["task_key"],
          task.get("notebook_task", {}).get("notebook_path", PIPELINE_ID))

if not apply_changes:
    print("DRY RUN: No changes applied. Inspect the plan, then select apply_changes=true.")
else:
    backup_path = save_backup(client, current.settings)
    print("Saved private job-settings backup:", backup_path)
    # The backup can take time. Recheck the exact settings and active runs
    # immediately before updating; this is not an atomic server-side lock.
    refreshed = client.jobs.get(job_id=JOB_ID)
    if not refreshed.settings or refreshed.settings.as_dict() != current.settings.as_dict():
        raise RuntimeError("Existing job settings changed during upgrade review")
    if next(iter(client.jobs.list_runs(job_id=JOB_ID, active_only=True, limit=1)), None) is not None:
        raise RuntimeError("Existing job became active during upgrade review")
    client.jobs.update(
        job_id=JOB_ID,
        new_settings=jobs.JobSettings(
            tasks=[jobs.Task.from_dict(task) for task in plan],
            max_concurrent_runs=1,
        ),
    )
    after = client.jobs.get(job_id=JOB_ID)
    if check_job(after.settings) != schedule_before:
        raise RuntimeError("Job schedule changed unexpectedly")
    actual = {task.task_key: task for task in (after.settings.tasks or [])}
    if set(actual) != {t["task_key"] for t in plan}:
        raise RuntimeError("Updated job task keys differ from planned tasks")
    if actual["refresh_pipeline"].pipeline_task.pipeline_id != PIPELINE_ID:
        raise RuntimeError("Pipeline ID changed unexpectedly")
    print("UPDATED EXISTING JOB IN PLACE:", JOB_ID)
    if verify_now:
        before_count = spark.sql(
            f"SELECT COUNT(*) AS n FROM workspace.{GOLD}.patient_360"
        ).first()["n"]
        print("Patient 360 before run:", before_count)
        result = client.jobs.run_now(job_id=JOB_ID).result()
        latest = client.jobs.get_run(run_id=result.run_id)
        status = str(latest.state.result_state) if latest.state else ""
        if not status.endswith("SUCCESS"):
            raise RuntimeError(f"Job failed: run_id={result.run_id}, result_state={status}")
        after_count = spark.sql(
            f"SELECT COUNT(*) AS n FROM workspace.{GOLD}.patient_360"
        ).first()["n"]
        print("Patient 360 after run:", after_count)
        # num_patients may be 'random': validate against the count this run
        # actually chose. Task values are NOT readable via the SDK's
        # jobs.get_run_output in this environment (RunOutput has no
        # task_values field), so read the immutable generator manifest that
        # the generator task wrote for this exact run ID instead — the same
        # authoritative source 06_validate uses.
        manifest_path = f"/Volumes/workspace/{SCHEMA}/landing/manifests/{result.run_id}.json"
        manifest = json.loads(dbutils.fs.head(manifest_path, 65536))
        # manifest["run_id"] is a string; the SDK's result.run_id is an int.
        # Compare as strings, or every verification run falsely reports a
        # generator-manifest mismatch.
        if manifest.get("run_id") != str(result.run_id):
            raise RuntimeError(
                f"Generator manifest {manifest_path} does not match run {result.run_id}"
            )
        if type(manifest.get("num_patients")) is not int or not 50 <= manifest["num_patients"] <= 2000:
            raise RuntimeError("Invalid generator patient count in verification run")
        expected_new = int(manifest["num_patients"])
        if after_count - before_count != expected_new:
            raise RuntimeError(
                f"Expected +{expected_new} synthetic patients, observed {after_count - before_count}"
            )
        print(f"PASS: end-to-end live Patient 360 count increased by {expected_new}")
