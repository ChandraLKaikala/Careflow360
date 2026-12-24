"""Submit a bounded manual check of CareFlow's real training and fallback code.

Example: python scripts/submit_temporal_training_check.py --workspace-folder
/Workspace/Users/your-account/.project-archive/careflow360-model-validation
The job writes only its uniquely named test model, experiment and notebook.
Requires the Databricks CLI authenticated to the synthetic CareFlow workspace.
"""
import argparse
from hashlib import sha256
from inspect import getsource
from datetime import datetime, timezone
import json
import os
from pathlib import Path, PurePosixPath
import subprocess
from tempfile import TemporaryDirectory
import uuid

REPO = Path(__file__).resolve().parents[1]
WORKSPACE = "https://dbc-11dcf304-ed66.cloud.databricks.com"

def confidence_coverage(labels, probabilities, classes):
    """Measure raw confidence against independent synthetic labels at fixed thresholds."""
    import numpy as np

    truth = np.asarray(labels)
    probs = np.asarray(probabilities)
    classes = np.asarray(classes)
    if (truth.ndim != 1 or len(truth) == 0 or classes.ndim != 1
            or truth.dtype.kind not in "iu" or classes.dtype.kind not in "iu"
            or not np.isin(classes, np.arange(1, 6)).all()
            or len(classes) < 2 or len(np.unique(classes)) != len(classes)
            or probs.dtype.kind not in "iuf" or probs.shape != (len(truth), len(classes))
            or not np.isin(truth, classes).all() or not np.isfinite(probs).all()
            or np.any((probs < 0) | (probs > 1))
            or not np.allclose(probs.sum(axis=1), 1.0, rtol=0, atol=1e-8)):
        raise ValueError("Invalid held-out labels or class probabilities")
    confidence = probs.max(axis=1)
    correct = classes[probs.argmax(axis=1)] == truth
    output = []
    for threshold in (0.0, 0.5, 0.75, 0.9):
        selected = confidence >= threshold
        n = int(selected.sum())
        output.append({
            "raw_probability_threshold": threshold,
            "encounters": n,
            "coverage": n / len(truth),
            "correct": int(correct[selected].sum()),
            "accuracy": float(correct[selected].mean()) if n else None,
            "confidence_minus_accuracy": (
                float(confidence[selected].mean() - correct[selected].mean()) if n else None
            ),
        })
    return output


def complete_run_inventory(runs):
    ids = [run.info.run_id for run in runs]
    if (len(ids) > 25 or getattr(runs, "token", None)
            or any(not isinstance(run_id, str) or not run_id or run_id != run_id.strip() for run_id in ids)
            or len(set(ids)) != len(ids)):
        raise RuntimeError("Shadow run inventory is incomplete or ambiguous")
    return tuple(sorted(ids))


TEMPORAL_CHECK = '''
# A true later-time evaluation on eligible patient IDs that were never available at training cutoff.
cutoff = F.lit(attempt_time)
observed_through = F.lit(datetime.now(timezone.utc))
before_ids = training_intake_facts.select("patient_id").distinct()
after = intake_facts.where(
    (F.col("triage_ts") > cutoff) & (F.col("_ingest_ts") > cutoff)
    & (F.col("triage_ts") <= observed_through) & (F.col("_ingest_ts") <= observed_through)
).join(before_ids, ["patient_id"], "left_anti")
future = after.orderBy("triage_ts", "patient_id", "encounter_id").limit(4001).toPandas()
if not 100 <= len(future) <= 4000:
    raise RuntimeError("Temporal holdout requires 100 to 4000 eligible encounters")
for field in ("triage_ts", "_ingest_ts"):
    stamps = pd.to_datetime(future[field], utc=True)
    if stamps.isna().any() or stamps.min() <= attempt_time:
        raise RuntimeError("Temporal holdout includes an invalid or non-later timestamp")
holdout = future[features]
labels = future.triage_acuity
predicted = approved_pipeline.predict(holdout)
probs = approved_pipeline.predict_proba(holdout)
verify_incumbent_inference(approved_pipeline, holdout, batch_outputs=(predicted, probs))
# Retry the normal entry point after a lost acknowledgement, with fitting forbidden.
from unittest.mock import patch
original_runs = complete_run_inventory(client.search_runs([experiment.experiment_id], max_results=26))
with patch.object(RandomForestClassifier,"fit",side_effect=AssertionError("retry attempted a second fit")):
    restored = train_candidate(champion_version)
if (restored.version, restored.run_id) != (champion_version.version, champion_version.run_id):
    raise RuntimeError("Temporal retry returned a different release")
if complete_run_inventory(client.search_runs([experiment.experiment_id], max_results=26)) != original_runs:
    raise RuntimeError("Temporal retry changed the training run inventory")
release = client.get_run(champion_version.run_id)
context={k:v for k,v in release.data.tags.items() if k.startswith("careflow_")}
if release.data.tags.get("release_decision") != "promoted":
    raise RuntimeError("Shadow training did not record a completed promotion")
# Trigger the candidate-mismatch path with a deliberately wrong expectation, reusing
# only the registered shadow version. The original model, holdout and alias remain fixed.
with mlflow.start_run(run_name="recover-injected-probability-mismatch") as injected:
    incorrect=probs[:16].copy()
    incorrect[0]=0.0
    verified_fallback=release_candidate_or_keep_incumbent(champion_version,champion_version.run_id,
        holdout.head(16),predicted[:16],context,incorrect,approved_pipeline.classes_)
if (verified_fallback.version, verified_fallback.run_id) != (champion_version.version, champion_version.run_id):
    raise RuntimeError("Registry fallback returned a different Champion")
if client.get_run(injected.info.run_id).data.tags.get("release_decision") != "retained_champion_registry_unverified":
    raise RuntimeError("Registry fallback did not record the expected decision")
versions = client.search_model_versions(f"name = '{full_model_name}'", max_results=2)
if (len(versions) != 1 or getattr(versions, "token", None)
        or (versions[0].version, versions[0].run_id) != (champion_version.version, champion_version.run_id)):
    raise RuntimeError("Expected exactly the existing verified shadow release")
report={"shadow_model":full_model_name,"version":str(approved_version),"ready":verified_fallback.status,
"training_run":approved_run_id,"cutoff":attempt_time.isoformat(),"train_rows":int(release.data.metrics["train_rows"]),
"internal_holdout_rows":int(release.data.metrics["test_rows"]), "internal_f1_macro":release.data.metrics["f1_macro"],
"future_confidence_coverage":confidence_coverage(labels,probs,approved_pipeline.classes_),
"future_rows":len(future),"future_patients":int(future.patient_id.nunique()),
"future_first":str(future.triage_ts.min()),"future_last":str(future.triage_ts.max()),
"future_f1_macro":float(f1_score(labels,predicted,average="macro")),
"future_accuracy":float(accuracy_score(labels,predicted)),"future_brier":float(np.mean(np.sum((probs-(np.asarray(labels)[:,None]==approved_pipeline.classes_[None,:]))**2,axis=1))),
"future_ordinal_mae":float(np.mean(np.abs(predicted-np.asarray(labels)))),
"class4_n":int((labels==4).sum()),"class4_correct":int(((predicted==4)&(np.asarray(labels)==4)).sum()),
"retry_no_fit":True,"verified_fallback":True,"patient_overlap":0}
dbutils.notebook.exit(json.dumps(report))
'''

def validation_folder(value):
    if not isinstance(value, str) or any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError("Invalid validation workspace folder")
    if any(part in ("", ".", "..") or part != part.strip() for part in value.split("/")[1:]):
        raise ValueError("Use a canonical validation workspace folder")
    folder = PurePosixPath(value)
    if folder.parts[:3] != ("/", "Workspace", "Users") or len(folder.parts) < 6:
        raise ValueError("Use a validation subfolder under the owning Workspace user directory.")
    return folder


def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate Databricks submission evidence")
        result[key] = value
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace-folder", required=True)
    parser.add_argument("--cutoff", default="2026-11-02T00:00:00Z")
    parser.add_argument("--cli", default="databricks")
    args = parser.parse_args()
    cutoff = datetime.fromisoformat(args.cutoff.replace("Z", "+00:00"))
    if cutoff.tzinfo is None or cutoff >= datetime.now(timezone.utc):
        raise ValueError("Use a historical timezone-aware cutoff.")
    folder = validation_folder(args.workspace_folder)
    if os.environ.get("DATABRICKS_HOST", "").rstrip("/") != WORKSPACE:
        raise ValueError("Set DATABRICKS_HOST to the expected CareFlow workspace before submitting")
    key = uuid.uuid4().hex[:12]
    name = "triage_training_validation_" + key
    experiment = str(folder / ("training_" + key))
    notebook = str(folder / ("check_" + key))
    source_file = REPO / "src/notebooks/04_train_triage_model.py"
    source_bytes = source_file.read_bytes()
    source = source_bytes.decode("utf-8")
    revision = sha256(source_bytes).hexdigest()
    marker = "# Batch scoring stores one prediction"
    target = 'full_model_name = f"{catalog}.{schema}.{model_name}"'
    if source.count(marker) != 1 or source.count(target) != 1:
        raise RuntimeError("Review the training/scoring boundary before running this check.")
    if source.index(target) >= source.index(marker):
        raise RuntimeError("Training model guard must precede scoring boundary.")
    guard = (
        f"\nif full_model_name != {'workspace.careflow360_gold.' + name!r} or experiment_path != {experiment!r}:"
        "\n    raise RuntimeError('Validation parameters do not identify the isolated model and experiment')"
    )
    source = (source.split(marker)[0].replace(target, target + guard)
              + "\n" + getsource(confidence_coverage) + "\n" + getsource(complete_run_inventory) + TEMPORAL_CHECK)
    compile(source, "<isolated-careflow-training>", "exec")
    params = {"catalog":"workspace","schema":"careflow360_gold","pipeline_schema":"careflow360",
              "model_name":name,"experiment_path":experiment,"training_mode":"force",
              "job_started_at":cutoff.isoformat(),"model_code_revision":revision}
    payload = {"run_name":"CareFlow isolated actual training and chronological evaluation",
               "timeout_seconds":1200,"idempotency_token":"careflow-temporal-"+key,
               "tasks":[{"task_key":"verify_production_training",
                         "notebook_task":{"notebook_path":notebook,"base_parameters":params}}]}
    # Never retry a potentially accepted submission after losing its response.
    # Keep the unique identifiers available for manual reconciliation.
    with TemporaryDirectory() as directory:
        source_path = Path(directory)/"check.py"
        request_path = Path(directory)/"job.json"
        source_path.write_text(source, encoding="utf-8")
        request_path.write_text(json.dumps(payload, allow_nan=False), encoding="utf-8")
        subprocess.run([args.cli,"workspace","mkdirs",str(folder)],check=True,timeout=60)
        subprocess.run([args.cli,"workspace","import",notebook,"--format","SOURCE","--language","PYTHON",
                        "--file",str(source_path)],check=True,timeout=60)
        try:
            run = json.loads(subprocess.check_output([args.cli,"jobs","submit","--no-wait","--json",
                             "@"+str(request_path),"-o","json"],text=True,timeout=90), object_pairs_hook=unique_fields)
            if type(run.get("run_id")) is not int or run["run_id"] <= 0:
                raise ValueError("Missing positive job run ID")
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError, ValueError, AttributeError) as exc:
            raise RuntimeError(
                f"Submission outcome uncertain; do not resubmit until reconciled. "
                f"Idempotency token: {payload['idempotency_token']}; test notebook: {notebook}"
            ) from exc
    print(json.dumps({"run_id":run["run_id"],"test_model":"workspace.careflow360_gold."+name,
                      "test_experiment":experiment,"test_notebook":notebook},indent=2))


if __name__=="__main__":
    main()
