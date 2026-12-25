# Databricks notebook source
# /// script
# dependencies = ["mlflow-skinny[databricks]==3.18.1", "databricks-sdk==0.174.0", "scikit-learn==1.7.2"]
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # MLflow triage model
# MAGIC Portfolio-only multiclass model trained on synthetic/public data. This is **not** a clinically validated model.

# COMMAND ----------

import hashlib
import json
import numpy as np
import os
import re
from datetime import datetime, timedelta, timezone

os.environ["MLFLOW_USE_DATABRICKS_SDK_MODEL_ARTIFACTS_REPO_FOR_UC"] = "true"
import mlflow
import mlflow.sklearn
import pandas as pd
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient
from pyspark.sql.window import Window
from pyspark.sql import functions as F
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.metrics import accuracy_score, balanced_accuracy_score, f1_score, precision_score, recall_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder
import math

# COMMAND ----------

def widget(name, default):
    try:
        dbutils.widgets.text(name, str(default), name)
    except Exception:
        pass
    try:
        return dbutils.widgets.get(name)
    except Exception:
        return str(default)


def require_model_source_revision(revision):
    if not re.fullmatch(r"[0-9a-f]{64}", revision) or revision == "0" * 64:
        raise ValueError("A SHA-256 model source revision is required")


def resolve_model_attempt(start, job_run_id, revision, now, *, start_ms=""):
    if job_run_id:
        if not re.fullmatch(r"[0-9]{13}", start_ms):
            raise ValueError("job_started_at_ms must be Databricks job start in Unix milliseconds")
        cutoff = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=int(start_ms))
        if not datetime(2000, 1, 1, tzinfo=timezone.utc) <= cutoff <= now + timedelta(minutes=5):
            raise ValueError("job_started_at_ms is outside the supported job start range")
        require_model_source_revision(revision)
        return cutoff
    if start_ms:
        raise ValueError("job_started_at_ms requires a Databricks job run ID")
    if not start:
        return now
    try:
        cutoff = datetime.fromisoformat(start[:-1] + "+00:00" if start.endswith("Z") else start)
    except ValueError as error:
        raise ValueError("job_started_at must be an ISO 8601 timestamp with an offset") from error
    if cutoff.utcoffset() is None:
        raise ValueError("job_started_at must include a UTC offset")
    cutoff = cutoff.astimezone(timezone.utc)
    if cutoff > now + timedelta(minutes=5):
        raise ValueError("job_started_at exceeds the allowed five minutes of clock skew")
    return cutoff


catalog = widget("catalog", spark.sql("SELECT current_catalog() AS c").first()["c"])
schema = widget("schema", "careflow360_gold")
model_code_revision = widget("model_code_revision", "interactive-unversioned").strip()
experiment_path = widget("experiment_path", f"/Workspace/Users/{spark.sql('SELECT current_user() AS u').first()['u']}/careflow360/triage_experiment")
model_name = widget("model_name", "triage_acuity_model")
pipeline_schema = widget("pipeline_schema", schema.removesuffix("_gold"))
replay_run_id = widget("replay_run_id", "").strip()
scoring_job_run_id = widget("scoring_job_run_id", "").strip() or None
attempt_time = resolve_model_attempt(widget("job_started_at", "").strip(), scoring_job_run_id,
                                     model_code_revision, datetime.now(timezone.utc),
                                     start_ms=widget("job_started_at_ms", "").strip())
if replay_run_id and not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", replay_run_id):
    raise ValueError("Invalid replay_run_id")
max_scoring_batches = int(widget("max_scoring_batches", "2"))
if not 1 <= max_scoring_batches <= 8:
    raise ValueError("max_scoring_batches must be between 1 and 8")
for label, identifier in (("catalog", catalog), ("schema", schema), ("pipeline_schema", pipeline_schema), ("model_name", model_name)):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
        raise ValueError(f"Unsafe {label} identifier: {identifier!r}")

full_model_name = f"{catalog}.{schema}.{model_name}"
# DAB uses triage_training in the Gold presentation schema; the unified
# quickstart uses gold_triage_training. Detect the existing table explicitly.
presentation_source = f"{catalog}.{schema}.triage_training"
unified_source = f"{catalog}.{schema}.gold_triage_training"
if spark.catalog.tableExists(presentation_source):
    source_table = presentation_source
    prediction_table = f"{catalog}.{schema}.triage_predictions"
    current_patient_table = f"{catalog}.{schema}.patient_360"
elif spark.catalog.tableExists(unified_source):
    source_table = unified_source
    prediction_table = f"{catalog}.{schema}.gold_triage_predictions"
    current_patient_table = f"{catalog}.{schema}.gold_patient_360"
else:
    raise RuntimeError(f"Missing training source: {presentation_source} or {unified_source}")
if not spark.catalog.tableExists(current_patient_table):
    raise RuntimeError(f"Current-patient scoring table is missing: {current_patient_table}")
print("Training source:", source_table)
print("Current-patient scoring source:", current_patient_table)
print("Registered model:", full_model_name)

# COMMAND ----------

# Project only the bounded feature contract before collecting data into pandas.
# Avoid copying unused pipeline metadata to the quota-limited serverless driver.
numeric = [
    "age", "systolic_bp", "diastolic_bp", "heart_rate", "respiratory_rate",
    "temperature_c", "spo2", "gcs_total", "pain_score", "num_prior_visits",
    "arrival_hour", "shock_index"
]
categorical = ["arrival_mode", "arrival_day", "sex"]
features = numeric + categorical

encounter_keys = ["patient_id", "encounter_id"]
# Silver retains intake facts for superseded encounters. An insert-only prediction
# consumes one durable encounter key even if Patient 360 has advanced to a revisit.
def intake_fact_query(table, *, historical=False):
    cutoff = "AND event_ts <= :training_cutoff AND _ingest_ts <= :training_cutoff" if historical else ""
    columns = ", ".join(features)
    return f"""
        WITH payloads AS (
            SELECT patient_id, encounter_id, event_id, event_ts, min(_ingest_ts) AS _ingest_ts,
                   triage_acuity, {columns}
            FROM {table}
            WHERE length(trim(patient_id)) > 0 AND trim(patient_id) = patient_id
              AND length(trim(encounter_id)) > 0 AND trim(encounter_id) = encounter_id
              AND length(trim(event_id)) > 0 AND trim(event_id) = event_id
              AND event_ts IS NOT NULL AND triage_acuity IN (1,2,3,4,5)
              {cutoff}
            GROUP BY patient_id, encounter_id, event_id, event_ts, triage_acuity, {columns}
        ), checked AS (
            SELECT *, count(*) OVER (PARTITION BY event_id) AS variants FROM payloads
        ), ranked AS (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY patient_id, encounter_id ORDER BY event_ts, event_id
            ) AS intake_rank
            FROM checked WHERE variants = 1
        )
        SELECT patient_id, encounter_id, event_id AS intake_event_id, event_ts AS triage_ts,
               _ingest_ts, triage_acuity, {columns}
        FROM ranked WHERE intake_rank = 1
    """



intake_source = f"{catalog}.{pipeline_schema}.silver_triage"
intake_facts = spark.sql(intake_fact_query(intake_source))
# Only facts visible by the cutoff can compete to become the historical intake.
training_intake_facts = spark.sql(intake_fact_query(intake_source, historical=True),
                                 args={"training_cutoff": attempt_time})
df = training_intake_facts.select(*encounter_keys, "triage_acuity", *features)
# A deterministic, quota-bounded sample prevents the pandas driver from
# exhausting Free Edition as the number of synthetic encounters grows.
# xxhash64 balances old and new patient encounters; do not use an unseeded
# take()/limit() as a substitute for a stable sampling order.
max_local_rows = int(widget("max_local_rows", "4000"))
if max_local_rows < 100 or max_local_rows > 4000:
    raise ValueError("max_local_rows must be between 100 and 4000 in Free Edition")
# Split by *patient*, not encounter: legacy synthetic history has
# multiple encounters for each patient and a row split inflates metrics.
PATIENT_PARTITION = "careflow-patient-v1"


def split_patient_holdout(features_df, labels, patient_ids):
    # A fixed random seed still reshuffles patients when the population changes.
    # Keep the first quarter of SHA-256 buckets held out, even across releases.
    train_idx, test_idx = [], []
    for index, patient in enumerate(patient_ids):
        if not isinstance(patient, str) or not patient or patient != patient.strip():
            raise ValueError("A valid patient ID is required for the stable holdout")
        bucket = hashlib.sha256(f"{PATIENT_PARTITION}:{patient}".encode("utf-8")).digest()[0]
        (test_idx if bucket < 64 else train_idx).append(index)
    train_groups = set(patient_ids.iloc[train_idx])
    test_groups = set(patient_ids.iloc[test_idx])
    if train_groups & test_groups:
        raise AssertionError("Patient leakage detected across train/test split")
    train_labels = labels.iloc[train_idx]
    test_labels = labels.iloc[test_idx]
    if train_labels.nunique() < 2 or test_labels.nunique() < 2:
        raise ValueError("Insufficient patient-level diversity after train/test split")
    return (
        features_df.iloc[train_idx], features_df.iloc[test_idx],
        train_labels, test_labels, train_groups, test_groups,
    )


def beats_majority_baseline(results):
    """Allow promotion only when the patient-held-out demo beats its baseline.

    A failed retrain must leave the existing Champion alias unchanged. This
    guard is NOT a clinical performance or safety validation.
    """
    required = ("f1_macro", "dummy_f1_macro",
                "balanced_accuracy", "dummy_balanced_accuracy")
    if not all(math.isfinite(float(results[name])) for name in required):
        return False
    return (
        results["f1_macro"] > results["dummy_f1_macro"]
        and results["balanced_accuracy"] >= results["dummy_balanced_accuracy"]
    )

# COMMAND ----------

experiment = mlflow.set_experiment(experiment_path)
mlflow.set_registry_uri("databricks-uc")

def find_champion_version(registry_client, model_name, alias="Champion"):
    """Return the aliased Champion version, or None only for a genuine first
    install (the registered model or the alias does not exist yet).

    Permission, authentication, and registry service failures MUST propagate:
    silently treating them as "no previous Champion" could replace a deployed
    model on a transient error. Only an explicit not-found returns None.
    """
    try:
        return registry_client.get_model_version_by_alias(model_name, alias)
    except MlflowException as exc:
        error_code = str(getattr(exc, "error_code", "") or "")
        if error_code in {"RESOURCE_DOES_NOT_EXIST", "RESOURCE_NOT_FOUND"}:
            return None
        if error_code == "INVALID_PARAMETER_VALUE":
            # Older registry implementations may report an explicitly missing alias
            # as an invalid parameter. Other validation errors must stop bootstrap.
            detail = str(exc).casefold().removeprefix("invalid_parameter_value:").strip().rstrip(".")
            name = alias.casefold()
            if detail in {f"no such alias: {name}", f"registered model alias '{name}' does not exist"}:
                return None
        raise


def evaluate_version_on_holdout(model_uri, X_test, y_test):
    """Score one registered version on THIS run's patient-held-out rows.

    Metrics logged by a previous run were computed on a different test
    dataset; comparing them with this run's candidate metrics is invalid.
    Both versions are re-scored on identical rows instead.
    """
    loaded = mlflow.sklearn.load_model(model_uri)
    preds = loaded.predict(X_test)
    result = {
        "f1_macro": float(f1_score(y_test, preds, average="macro", zero_division=0)),
        "balanced_accuracy": float(balanced_accuracy_score(y_test, preds)),
    }
    outcomes = list(y_test)
    predictions = list(preds)
    for label in range(1, 6):
        matches = [predicted for actual, predicted in zip(outcomes, predictions) if actual == label]
        result[f"class_{label}_support"] = len(matches)
        result[f"class_{label}_recall"] = (
            sum(predicted == label for predicted in matches) / len(matches) if matches else None
        )
    return result


def class_support_ready(metrics):
    """A synthetic release requires at least 20 held-out examples per class."""
    for label in range(1, 6):
        support = metrics.get(f"class_{label}_support")
        recall = metrics.get(f"class_{label}_recall")
        if support is None or support < 20 or recall is None or not 0 <= recall <= 1:
            return False
    return True


def class_recall_nonregression(candidate, champion):
    """Do not trade more than five recall percentage points in any class."""
    if not class_support_ready(candidate) or not class_support_ready(champion):
        return False
    for label in range(1, 6):
        if candidate[f"class_{label}_support"] != champion[f"class_{label}_support"]:
            return False
        if champion[f"class_{label}_recall"] - candidate[f"class_{label}_recall"] > 0.05 + 1e-12:
            return False
    return True


def candidate_wins_same_holdout(candidate_metrics, champion_metrics):
    """Promotion gate: the candidate must meet or beat the incumbent on BOTH
    decision metrics, computed on the SAME holdout rows. The majority-class
    baseline gate has already been enforced upstream in this run."""
    return (
        candidate_metrics["f1_macro"] >= champion_metrics["f1_macro"]
        and candidate_metrics["balanced_accuracy"] >= champion_metrics["balanced_accuracy"]
        and max(candidate_metrics[k] - champion_metrics[k] for k in ("f1_macro","balanced_accuracy")) >= 0.005
    )


def verification_digest(run_id, context, replay):
    """Bind the canonical replay to this fit, including its reviewed notebook revision."""
    import hashlib
    import json
    payload = [run_id, context["careflow_training_manifest"], context["careflow_model_code_revision"], replay]
    if "careflow_patient_partition" in context:
        partition = [context.get(key) for key in (
            "careflow_patient_partition", "careflow_incumbent_partition",
            "careflow_train_cohort", "careflow_test_cohort", "careflow_evaluated_champion")]
        if any(not isinstance(item, str) or not item for item in partition):
            raise RuntimeError("Incomplete patient partition evidence in verification digest")
        payload.append(partition)
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def resume_training_decision(champion_version, context):
    previous = client.search_runs(
        [experiment.experiment_id],
        f"tags.careflow_release_key = '{context['careflow_release_key']}' AND tags.careflow_registered_model = '{full_model_name}'",
        order_by=["attributes.start_time DESC"], max_results=26,
    )
    # A later interrupted worker must not hide durable evidence from an earlier attempt.
    if len(previous) > 25 or getattr(previous, "token", None):
        raise RuntimeError("Too many matching training attempts for automatic release recovery")
    # A recorded active run can still be fitting. A second worker must not fit over it.
    if any(attempt.info.status in {"RUNNING", "SCHEDULED"} for attempt in previous):
        raise RuntimeError("A matching training attempt is still active; reconcile it before retrying")
    completed_decisions = {"promoted", "retained_champion_baseline", "retained_champion_holdout",
                           "retained_champion_class_support", "retained_champion_class_recall"}
    durable = [attempt for attempt in previous
               if attempt.data.tags.get("release_decision") in completed_decisions
               or "registered_model_version" in attempt.data.tags
               or "verification_artifact" in attempt.data.tags]
    if len(durable) > 1:
        raise RuntimeError("Multiple training runs have durable evidence for the same release")
    if durable:
        last = durable[0]
        decision = last.data.tags.get("release_decision")
        recorded = last.data.tags.get("registered_model_version")
        repair_version = None
        if decision == "promoted" or "registered_model_version" in last.data.tags:
            # Both old and new tag orders can be interrupted. A completed release
            # must respect a subsequent operator rollback or newer promotion.
            if decision in completed_decisions and decision != "promoted":
                raise RuntimeError("Rejected candidate has contradictory promotion evidence")
            if "registered_model_version" in last.data.tags and (
                    not isinstance(recorded, str) or not re.fullmatch(r"[1-9][0-9]*", recorded)):
                raise RuntimeError("Invalid registered model version in promotion receipt")
            if not (decision == "promoted" and recorded and last.info.status == "FINISHED"):
                if (champion_version is None or champion_version.status != "READY"
                        or champion_version.run_id != last.info.run_id
                        or (recorded and recorded != str(champion_version.version))):
                    raise RuntimeError("Interrupted promotion does not match the current Champion")
                repair_version = str(champion_version.version)
        if decision in completed_decisions and repair_version is None:
            if champion_version is None:
                raise RuntimeError("Completed release exists but the expected Champion alias is missing")
            return champion_version
        evidence = last.data.tags.get("verification_artifact")
        if evidence not in ("complete", "complete-v2"):
            raise RuntimeError("Invalid training verification artifact status")
        # Restore the original verified cohort, even if new inputs have arrived.
        original = {key: value for key,value in last.data.tags.items() if key.startswith("careflow_")}
        require_model_source_revision(original.get("careflow_model_code_revision", ""))
        replay = mlflow.artifacts.load_dict(f"runs:/{last.info.run_id}/release_verification.json")
        # A partial fixture can agree perfectly on a subset of the original holdout.
        # Validate the saved feature keys before pandas can silently pad or drop them.
        n = last.data.metrics["test_rows"] if "test_rows" in last.data.metrics else None
        if (not isinstance(replay, dict) or not isinstance(replay.get("rows"), list)
                or type(n) not in (float, int) or not 1 <= n <= 4000 or len(replay["rows"]) != n
                or original.get("careflow_feature_schema") != ",".join(features)
                or any(not isinstance(row, dict) or set(row) != set(features) for row in replay["rows"])
                or not isinstance(replay.get("classes"), list) or len(replay["classes"]) != 5
                or not isinstance(replay.get("predictions"), list) or len(replay["predictions"]) != n
                or not isinstance(replay.get("probabilities"), list) or len(replay["probabilities"]) != n
                or any(not isinstance(row, list) or len(row) != 5 for row in replay["probabilities"])):
            raise RuntimeError("Saved verification evidence differs from the original holdout contract")
        if evidence == "complete-v2" or "verification_sha256" in last.data.tags:
            if last.data.tags.get("verification_sha256") != verification_digest(last.info.run_id, original, replay):
                raise RuntimeError("Saved verification digest differs from the original training run")
        if repair_version is not None:
            # Verify the original UC artifact without registering or moving an alias.
            exact = register_verified_candidate(
                last.info.run_id, pd.DataFrame(replay["rows"], columns=features),
                replay["predictions"], original, replay["probabilities"], replay["classes"],
                verify_only_version=repair_version)
            with mlflow.start_run(run_id=last.info.run_id):
                mlflow.set_tag("registered_model_version", repair_version)
                mlflow.set_tag("release_decision", "promoted")
            return exact
        with mlflow.start_run(run_id=last.info.run_id):
            return release_candidate_or_keep_incumbent(
                champion_version,last.info.run_id,pd.DataFrame(replay["rows"],columns=features),
                replay["predictions"],original,replay["probabilities"],replay["classes"])
    return None


def patient_cohort_digest(groups):
    encoded = json.dumps(sorted(groups), separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def incumbent_partition_evidence(champion, registry):
    """Record a matching split policy only for a bound, completed training run."""
    import hashlib
    if champion is None:
        return "NO_INCUMBENT"
    tags = champion.tags or {}
    if (champion.status != "READY" or not champion.run_id
            or tags.get("careflow_patient_partition") != PATIENT_PARTITION
            or tags.get("careflow_model_code_revision") != model_code_revision
            or tags.get("careflow_registered_model") != full_model_name):
        return "UNKNOWN"
    # A legacy digest alone cannot establish which patients were held out.
    run = registry.get_run(champion.run_id)
    if (run.info.run_id != champion.run_id or run.info.status != "FINISHED"
            or run.data.tags.get("release_decision") != "promoted"
            or run.data.tags.get("registered_model_version") != str(champion.version)
            or run.data.params.get("train_test_strategy") != PATIENT_PARTITION):
        return "UNKNOWN"
    for field in ("careflow_training_manifest", "careflow_train_cohort", "careflow_test_cohort"):
        if not isinstance(tags.get(field), str) or not re.fullmatch(r"[a-f0-9]{64}", tags[field]):
            return "UNKNOWN"
    cohorts = {tags["careflow_train_cohort"], tags["careflow_test_cohort"]}
    if len(cohorts) != 2 or hashlib.sha256(b"[]").hexdigest() in cohorts:
        return "UNKNOWN"
    keys = ("careflow_training_manifest", "careflow_patient_partition", "careflow_model_code_revision",
            "careflow_registered_model", "careflow_train_cohort", "careflow_test_cohort")
    if any(tags[key] != run.data.tags.get(key) for key in keys):
        return "UNKNOWN"
    return "MATCHING_PARTITION_POLICY"


def train_candidate(champion_version):
    require_model_source_revision(model_code_revision)
    candidates = (
        df.orderBy(F.xxhash64("patient_id", "encounter_id"), "patient_id", "encounter_id")
        .limit(max_local_rows + 1)
        .toPandas()
    )
    training_capped = len(candidates) > max_local_rows
    pdf = candidates.iloc[:max_local_rows].copy()
    if len(pdf) < 100 or pdf["patient_id"].nunique() < 10:
        raise ValueError(
            "Need at least 100 training rows and 10 distinct patients for group-held-out evaluation"
        )
    print(f"Training examples: {len(pdf)}; sample capped: {training_capped}; "
          f"unique training patients: {pdf['patient_id'].nunique()}")

    X = pdf[features]
    y = pdf["triage_acuity"].astype(int)
    if y.nunique() < 2:
        raise ValueError("Training target contains fewer than 2 classes")

    numeric_pipe = Pipeline([("imputer", SimpleImputer(strategy="median"))])
    categorical_pipe = Pipeline([
        ("imputer", SimpleImputer(strategy="most_frequent")),
        ("onehot", OneHotEncoder(handle_unknown="ignore")),
    ])
    preprocessor = ColumnTransformer([
        ("numeric", numeric_pipe, numeric),
        ("categorical", categorical_pipe, categorical),
    ])
    model = RandomForestClassifier(
        n_estimators=96,
        max_depth=12,
        min_samples_leaf=2,
        random_state=42,
        class_weight="balanced_subsample",
        n_jobs=2,  # Limit Free Edition serverless CPU contention.
    )
    pipeline = Pipeline([("preprocessor", preprocessor), ("model", model)])


    context = training_release_manifest(pdf, pipeline, mode, attempt_time)
    context["careflow_registered_model"] = full_model_name
    context["careflow_evaluated_champion"] = (
        f"{champion_version.version}:{champion_version.run_id}" if champion_version else "no-champion"
    )
    context["careflow_feature_schema"] = ",".join(features)
    context["careflow_training_cutoff"] = attempt_time.isoformat()
    context["careflow_model_code_revision"] = model_code_revision
    # Resolve an existing weekly receipt before applying the current split.
    # An older run must always recover from its original verification artifact.
    resumed = resume_training_decision(champion_version, context)
    if resumed is not None:
        return resumed
    X_train, X_test, y_train, y_test, train_groups, test_groups = (
        split_patient_holdout(X, y, pdf["patient_id"])
    )

    context["careflow_patient_partition"] = PATIENT_PARTITION
    context["careflow_incumbent_partition"] = incumbent_partition_evidence(champion_version, client)
    for role, groups in (("train", train_groups), ("test", test_groups)):
        context[f"careflow_{role}_cohort"] = patient_cohort_digest(groups)
    with mlflow.start_run(run_name="careflow360-random-forest", tags=context) as run:
        pipeline.fit(X_train, y_train)
        pred = pipeline.predict(X_test)

        dummy = DummyClassifier(strategy="most_frequent")
        dummy.fit(X_train, y_train)
        dummy_pred = dummy.predict(X_test)
        metrics = {
            "accuracy": float(accuracy_score(y_test, pred)),
            "balanced_accuracy": float(balanced_accuracy_score(y_test, pred)),
            "dummy_accuracy": float(accuracy_score(y_test, dummy_pred)),
            "dummy_balanced_accuracy": float(balanced_accuracy_score(y_test, dummy_pred)),
            "dummy_f1_macro": float(f1_score(y_test, dummy_pred, average="macro", zero_division=0)),
            "f1_macro": float(f1_score(y_test, pred, average="macro", zero_division=0)),
            "precision_macro": float(precision_score(y_test, pred, average="macro", zero_division=0)),
            "recall_macro": float(recall_score(y_test, pred, average="macro", zero_division=0)),
            "train_rows": int(len(X_train)),
            "test_rows": int(len(X_test)),
            "train_unique_patients": int(len(train_groups)),
            "test_unique_patients": int(len(test_groups)),
            "training_sample_capped": int(training_capped),
        }
        mlflow.log_params({
            "model_type": "RandomForestClassifier",
            "n_estimators": 96,
            "max_depth": 12,
            "train_test_strategy": PATIENT_PARTITION,
            "sampling_strategy": "stable_xxhash64_cap",
            "max_local_rows": max_local_rows,
            "n_jobs": 2,
            "data_classification": "synthetic_or_public",
            "clinical_use": "prohibited_demo_only",
            "release_gate": "majority_baseline_then_same_holdout_champion_comparison_and_class_guard",
            "class_support_min": 20,
            "class_recall_max_drop": 0.05,
        })
        probabilities = pipeline.predict_proba(X_test)
        confidence = probabilities.max(axis=1)
        outcomes = np.asarray(y_test)
        truth = outcomes[:,None] == pipeline.classes_[None,:]
        metrics["multiclass_brier"] = float(np.mean(np.sum((probabilities-truth)**2,axis=1)))
        metrics["ordinal_absolute_error"] = float(np.mean(np.abs(pred-outcomes)))
        metrics["ordinal_errors_two_or_more"] = float(np.mean(np.abs(pred-outcomes)>=2))
        metrics["mean_max_probability"] = float(confidence.mean())
        reliability = []
        for start in range(0,100,10):
            mask = (confidence >= start/100) & (confidence < (start+10)/100 if start<90 else confidence<=1)
            if mask.any():
                reliability.append({"bin_lower":start/100,"n":int(mask.sum()),
                                    "mean_confidence":float(confidence[mask].mean()),
                                    "accuracy":float((pred[mask]==outcomes[mask]).mean())})
        mlflow.log_dict({"bins": reliability}, "holdout_reliability.json")
        for cls in sorted(set(outcomes)):
            mask = outcomes==cls
            metrics[f"class_{cls}_support"] = int(mask.sum())
            metrics[f"class_{cls}_recall"] = float((pred[mask]==cls).mean())
        mlflow.log_metrics(metrics)
        mlflow.log_dict(context, "training_release_manifest.json")
        mlflow.log_dict(training_feature_reference(X_train), "training_feature_reference.json")
        mlflow.set_tags(context)
        if not beats_majority_baseline(metrics):
            if champion_version is None:
                raise RuntimeError("Bootstrap candidate failed the majority baseline")
            mlflow.set_tag("release_decision", "retained_champion_baseline")
            return champion_version
        if not class_support_ready(metrics):
            if champion_version is None:
                raise RuntimeError("Bootstrap candidate has insufficient class-specific evaluation support")
            mlflow.set_tag("release_decision", "retained_champion_class_support")
            return champion_version
        candidate_metrics = metrics
        if champion_version is not None:
            champion_metrics = evaluate_version_on_holdout(
                f"models:/{full_model_name}/{champion_version.version}", X_test, y_test
            )
            mlflow.log_metrics({f"incumbent_{key}": value for key, value in champion_metrics.items()
                                if value is not None})
            if not candidate_wins_same_holdout(candidate_metrics, champion_metrics):
                mlflow.set_tag("release_decision", "retained_champion_holdout")
                return champion_version
            if not class_recall_nonregression(candidate_metrics, champion_metrics):
                mlflow.set_tag("release_decision", "retained_champion_class_recall")
                return champion_version
        mlflow.sklearn.log_model(
            sk_model=pipeline,
            artifact_path="model",
            input_example=X_train.head(5),
            serialization_format="cloudpickle",
        )
        run_id = run.info.run_id

        classes = pipeline.classes_.tolist()
        replay = {"rows": json.loads(X_test.to_json(orient="records", double_precision=15)),
                  "predictions": pred.tolist(), "probabilities": probabilities.tolist(), "classes": classes}
        digest = verification_digest(run_id, context, replay)
        mlflow.log_dict(replay, "release_verification.json")
        mlflow.set_tags({"verification_artifact": "complete-v2", "verification_sha256": digest})
        return release_candidate_or_keep_incumbent(champion_version, run_id, X_test, pred, context,
                                                   probabilities, classes)


def training_release_manifest(sample, pipeline, mode, attempt_time):
    # Only the digest and release metadata leave this notebook. Model settings
    # participate in the digest to identify a different training contract.
    source = sample.to_json(orient="split", double_precision=15)
    params = repr(sorted(pipeline.named_steps["model"].get_params().items()))
    manifest_id = hashlib.sha256(f"careflow-triage-v3\n{model_code_revision}\n{source}\n{params}".encode()).hexdigest()
    week = attempt_time.date() - timedelta(days=(attempt_time.weekday() + 1) % 7)
    release_key = f"weekly-{week.isoformat()}" if mode == "weekly" else f"manual-{manifest_id}"
    return {"careflow_release_key": release_key, "careflow_training_manifest": manifest_id,
            "careflow_release_mode": mode, "careflow_training_rows": str(len(sample))}


def training_feature_reference(training):
    summary = {}
    for feature in numeric:
        observed = training[feature].dropna()
        summary[feature] = {
            "n": int(len(observed)),
            "mean": float(observed.mean()) if len(observed) else None,
            "sample_sd": float(observed.std()) if len(observed) > 1 else None,
        }
    return summary


def find_registered_release(release_context):
    page_size = 25
    page_limit = 10
    matches = []
    seen_tokens = set()
    seen_versions = set()
    page_token = None
    for _ in range(page_limit):
        try:
            versions = client.search_model_versions(
                f"name = '{full_model_name}'", max_results=page_size, page_token=page_token
            )
        except MlflowException as error:
            if page_token is not None or error.error_code not in {"RESOURCE_DOES_NOT_EXIST", "RESOURCE_NOT_FOUND"}:
                raise
            return None
        if len(versions) > page_size:
            raise RuntimeError("Registry response exceeds result limit")
        # Unity Catalog searches omit tags from the result. Read exact-version
        # metadata to reconcile READY and pending uploads safely.
        for item in versions:
            version = str(item.version)
            if not version.isascii() or not version.isdecimal() or version.startswith("0"):
                raise RuntimeError("Registry search returned an invalid model version")
            if version in seen_versions:
                raise RuntimeError("Registry search repeats model version")
            seen_versions.add(version)
            exact = client.get_model_version(full_model_name, version)
            if str(exact.version) != version:
                raise RuntimeError("Registry returned a different model version")
            if exact.tags.get("careflow_release_key") == release_context["careflow_release_key"]:
                matches.append(exact)
        next_token = getattr(versions, "token", None)
        if next_token in (None, "", b""):
            break
        if not isinstance(next_token, (str, bytes)):
            raise RuntimeError("Registry search returned an invalid continuation token")
        if next_token in seen_tokens:
            raise RuntimeError("Registry search repeats continuation token")
        seen_tokens.add(next_token)
        page_token = next_token
    else:
        raise RuntimeError("Registry search exceeds page limit")
    if len(matches) > 1:
        raise RuntimeError("Multiple registered candidates share this release key")
    if matches and matches[0].tags.get("careflow_training_manifest") != release_context["careflow_training_manifest"]:
        raise RuntimeError("This release already has a different training manifest")
    return matches[0] if matches else None


def register_verified_candidate(run_id, X_test, pred, release_context=None, probabilities=None, classes=None,
                                *, verify_only_version=None):
    import numpy as np
    registered = find_registered_release(release_context) if release_context else None
    if verify_only_version is not None and (registered is None or str(registered.version) != verify_only_version):
        raise RuntimeError("Interrupted promotion has no matching registered release")
    if registered is None:
        kwargs = {"tags": release_context} if release_context else {}
        try:
            registered = mlflow.register_model(f"runs:/{run_id}/model", full_model_name, **kwargs)
        except MlflowException:
            registered = find_registered_release(release_context) if release_context else None
            if registered is None:
                raise
    version = str(registered.version)
    if not version.isascii() or not version.isdecimal() or version.startswith("0"):
        raise RuntimeError("Registry returned an invalid model version")
    expected_run_id = run_id
    if (not isinstance(expected_run_id, str) or not expected_run_id or expected_run_id != expected_run_id.strip()
            or registered.run_id != expected_run_id):
        raise RuntimeError("Registered candidate has a different originating training run")
    # Read back the exact Unity Catalog artifact before changing the alias.
    exact = client.get_model_version(full_model_name, registered.version)
    if exact.status == "PENDING_REGISTRATION" and release_context:
        import time
        for delay in (2, 4, 8):
            time.sleep(delay)
            exact = client.get_model_version(full_model_name, registered.version)
            if exact.status != "PENDING_REGISTRATION":
                break
    if (str(exact.version) != str(registered.version)
            or exact.status != "READY" or exact.run_id != expected_run_id):
        raise RuntimeError("Registered artifact has unexpected readiness or run lineage")
    verified = mlflow.sklearn.load_model(f"models:/{full_model_name}/{registered.version}")
    observed_predictions = verified.predict(X_test)
    if list(observed_predictions) != list(pred):
        raise RuntimeError("Registered candidate predictions differ from the validated artifact")
    if probabilities is None or classes is None or len(classes) != 5:
        raise RuntimeError("Registered candidate requires five-class probability evidence")
    actual = np.asarray(verified.predict_proba(X_test))
    expected = np.asarray(probabilities)
    # Python considers True equal to 1. Check replay types before NumPy
    # promotes mixed booleans and integers to the same numeric dtype.
    if (any(isinstance(x, (bool, np.bool_)) for values in (pred, classes) for x in values)
            or actual.dtype.kind not in "iuf" or expected.dtype.kind not in "iuf"
            or np.any((expected < 0) | (expected > 1))
            or list(verified.classes_) != list(classes) or actual.shape != expected.shape
            or actual.shape != (len(X_test), len(classes))
            or not np.isfinite(actual).all()
            or not np.allclose(actual, expected, rtol=1e-9, atol=1e-12)):
        raise RuntimeError("Registered candidate probability outputs differ")
    # Agreement alone cannot certify two identically malformed outputs. Require
    # the same feature order and per-row checks as the daily scorer before aliasing.
    verify_incumbent_inference(verified, X_test, batch_outputs=(observed_predictions, actual))
    if release_context:
        observed = find_champion_version(client, full_model_name)
        if observed is not None and observed.status != "READY":
            raise RuntimeError("Current Champion is not READY")
        if observed is not None and (observed.version, observed.run_id) == (exact.version, exact.run_id):
            return exact
        if verify_only_version is not None:
            raise RuntimeError("Champion changed during promotion receipt recovery")
        incumbent_identity = f"{observed.version}:{observed.run_id}" if observed else "no-champion"
        if release_context.get("careflow_evaluated_champion") != incumbent_identity:
            raise RuntimeError("Champion differs from the incumbent used for candidate evaluation")
    try:
        client.set_registered_model_alias(full_model_name, "Champion", registered.version)
    except MlflowException:
        # An acknowledgement may have been lost after the server applied the write.
        observed = client.get_model_version_by_alias(full_model_name, "Champion")
        if observed.status != "READY" or observed.version != exact.version or observed.run_id != expected_run_id:
            raise
    observed = client.get_model_version_by_alias(full_model_name, "Champion")
    if observed.status != "READY" or observed.version != exact.version or observed.run_id != expected_run_id:
        raise RuntimeError("Champion alias readback does not match verified candidate")
    return exact

def verify_incumbent_inference(incumbent, cohort, *, batch_outputs=None):
    """Check the fallback probe or every output of an already scored batch."""
    import numpy as np
    if list(incumbent.feature_names_in_) != list(cohort.columns):
        raise RuntimeError("Incumbent model input schema differs from candidate cohort")
    probe = cohort.head(16) if batch_outputs is None else cohort
    if probe.empty:
        raise RuntimeError("No rows available to verify incumbent inference")
    labels = np.asarray(incumbent.classes_)
    if batch_outputs is None:
        batch_outputs = incumbent.predict(probe), incumbent.predict_proba(probe)
    predictions = np.asarray(batch_outputs[0])
    probabilities = np.asarray(batch_outputs[1])
    if (labels.ndim != 1 or labels.dtype.kind not in "iuf" or predictions.dtype.kind not in "iuf"
            or len(set(labels)) < 2 or len(set(labels)) != len(labels)
            or not set(labels).issubset({1, 2, 3, 4, 5})
            or probabilities.dtype.kind not in "iuf" or probabilities.shape != (len(probe), len(labels))
            or predictions.shape != (len(probe),)
            or not np.isfinite(probabilities).all()
            or np.any((probabilities < 0) | (probabilities > 1))
            or not np.allclose(probabilities.sum(axis=1), 1.0, rtol=0.0, atol=1e-8)
            or not np.array_equal(labels[probabilities.argmax(axis=1)], predictions)):
        raise RuntimeError("Incumbent model has incompatible classes or probability outputs")
    return predictions, probabilities.astype(float, copy=False)


def release_candidate_or_keep_incumbent(champion_version, run_id, X_test, predictions, release_context=None, probabilities=None, classes=None):
    try:
        if release_context:
            candidate = register_verified_candidate(run_id, X_test, predictions, release_context, probabilities, classes)
            mlflow.set_tag("registered_model_version", str(candidate.version))
            mlflow.set_tag("release_decision", "promoted")
            return candidate
        return register_verified_candidate(run_id, X_test, predictions)
    except (MlflowException, RuntimeError) as error:
        if champion_version is None:
            raise
        observed = find_champion_version(client, full_model_name)
        if (observed is None or observed.version != champion_version.version
                or observed.run_id != champion_version.run_id or observed.status != "READY"):
            raise
        incumbent = mlflow.sklearn.load_model(f"models:/{full_model_name}/{observed.version}")
        verify_incumbent_inference(incumbent, X_test)
        mlflow.set_tag("release_decision", "retained_champion_registry_unverified")
        mlflow.set_tag("release_error_type", type(error).__name__)
        dbutils.jobs.taskValues.set(key="model_release_health",value="INCUMBENT_FALLBACK")
        print(f"Candidate registry verification failed. Using verified incumbent version {observed.version}.")
        return observed


def load_approved_pipeline(champion):
    """Pin scoring to a READY numbered version and its recorded source run."""
    approved_version = str(champion.version)
    approved_run_id = champion.run_id
    if (champion.status != "READY" or not re.fullmatch(r"[1-9][0-9]*", approved_version)
            or not isinstance(approved_run_id, str) or not approved_run_id.strip()
            or approved_run_id != approved_run_id.strip()):
        raise RuntimeError("Expected a READY Champion with a numeric version and originating MLflow run ID")
    approved_pipeline = mlflow.sklearn.load_model(f"models:/{full_model_name}/{approved_version}")
    if list(approved_pipeline.feature_names_in_) != features:
        raise RuntimeError("Approved artifact does not match the daily inference feature contract")
    return approved_pipeline, approved_version, approved_run_id


client = MlflowClient()
champion_version = find_champion_version(client, full_model_name)
mode = widget("training_mode", "weekly")
if mode not in {"weekly", "force", "inference"}:
    raise ValueError("training_mode must be weekly, force or inference")
if champion_version is None and mode == "inference":
    raise RuntimeError("Inference requires an existing Champion")
if champion_version is None or mode == "force" or (mode == "weekly" and attempt_time.weekday() == 6):
    champion_version = train_candidate(champion_version)
approved_pipeline, approved_version, approved_run_id = load_approved_pipeline(champion_version)

# Batch scoring stores one prediction per *current encounter* — keyed by
# (patient_id, encounter_id) — while the full append-only history is kept:
# a returning patient's earlier encounters retain their stored predictions,
# and the CURRENT encounter still receives its own row.
def ensure_current_patient_coverage(scored, pair_count):
    if pair_count < 1:
        raise RuntimeError("Patient 360 has no current patient encounters to score")
    if len(scored) != pair_count:
        raise RuntimeError(
            f"Expected {pair_count} current patient encounters, but matched {len(scored)} "
            "training rows. Investigate missing/duplicate encounter keys."
        )
    if scored[["patient_id", "encounter_id"]].isna().any().any():
        raise RuntimeError("Scoring rows have null patient or encounter IDs")
    if any(not isinstance(key, str) or not key.strip()
           for column in ("patient_id", "encounter_id") for key in scored[column]):
        raise RuntimeError("Scoring rows have invalid patient or encounter IDs")
    if scored.duplicated(["patient_id", "encounter_id"]).any():
        raise RuntimeError("Scoring rows contain duplicate current patient encounters")


eligible_keys = intake_facts.select(*encounter_keys,"triage_ts")
current_keys = spark.table(current_patient_table).select(*encounter_keys)

def select_intake_keys(pending, replay_id, batch_size):
    priority = (
        F.col("patient_id").startswith(f"P{replay_id}-").desc()
        if replay_id else F.lit(False)
    )
    return pending.orderBy(priority, F.col("triage_ts").asc_nulls_last(), *encounter_keys).limit(batch_size)


if spark.catalog.tableExists(prediction_table):
    existing_columns = set(spark.table(prediction_table).columns)
    lineage = {"model_version": "STRING", "model_run_id": "STRING", "scored_at": "TIMESTAMP",
               "feature_snapshot_ts": "TIMESTAMP", "raw_max_probability": "DOUBLE",
               "intake_event_id": "STRING", "feature_inputs_ingested_at": "TIMESTAMP",
               "scoring_job_run_id": "STRING"}
    additions = [f"{k} {v}" for k, v in lineage.items() if k not in existing_columns]
    if additions:
        spark.sql(f"ALTER TABLE {prediction_table} ADD COLUMNS ({', '.join(additions)})")


def remaining_intake_keys():
    if spark.catalog.tableExists(prediction_table):
        return eligible_keys.join(
            spark.table(prediction_table).select(*encounter_keys),
            encounter_keys, "left_anti",
        )
    return eligible_keys


def lineage_predictions(pdf, feature_schema):
    # Raw forest probabilities have not been calibrated on real clinical data.
    predictions, probabilities = verify_incumbent_inference(
        approved_pipeline, pdf[features],
        batch_outputs=(approved_pipeline.predict(pdf[features]), approved_pipeline.predict_proba(pdf[features])),
    )
    pdf["raw_max_probability"] = probabilities.max(axis=1)
    pdf["predicted_triage_acuity"] = predictions.astype(int)
    return (
        spark.createDataFrame(pdf, schema=feature_schema.add("raw_max_probability", "double")
                              .add("predicted_triage_acuity", "long"))
        .withColumn("model_version", F.lit(approved_version))
        .withColumn("model_run_id", F.lit(approved_run_id))
        .withColumn("scored_at", F.current_timestamp())
        .withColumn("scoring_job_run_id", F.lit(scoring_job_run_id).cast("string"))
    )


# The deployed triage_predictions Delta table may have appendOnly enabled.
# Never overwrite or delete existing predictions. Insert-only MERGE at
# (patient_id, encounter_id) grain is idempotent: matched pairs stay put and
# a returning patient's new encounter is appended, preserving history.
def merge_prediction_rows(spark, target_name, view, keys, staged):
    # Spark SQL exposes the statement's own MERGE receipt on the serverless runtime.
    equality = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    row = spark.sql(f"""
        MERGE INTO {target_name} AS t USING {view} AS s ON {equality}
        WHEN NOT MATCHED THEN INSERT *
    """).first()
    metrics = row.asDict() if row is not None and hasattr(row, "asDict") else row
    inserted = metrics.get("num_inserted_rows") if isinstance(metrics, dict) else None
    if (type(inserted) is not int or not 0 <= inserted <= staged
            or any(key in metrics and (type(metrics[key]) is not int or metrics[key] != expected)
                   for key, expected in (("num_updated_rows", 0), ("num_deleted_rows", 0),
                                         ("num_affected_rows", inserted)))):
        raise RuntimeError("Unexpected insert-only prediction MERGE result")
    return inserted


def intake_history_count(spark, target_name):
    row = spark.sql(f"""
        SELECT COUNT(*) AS pairs, COALESCE(MAX(copies), 0) AS max_copies,
               COUNT(CASE WHEN patient_id IS NULL OR TRIM(patient_id) = ''
                            OR encounter_id IS NULL OR TRIM(encounter_id) = '' THEN 1 END) AS invalid_keys
        FROM (SELECT patient_id, encounter_id, COUNT(*) AS copies
              FROM {target_name} GROUP BY patient_id, encounter_id) AS encounters
    """).first()
    if row is None or row["invalid_keys"] != 0:
        raise RuntimeError("Existing prediction table has invalid patient or encounter IDs")
    if row["max_copies"] > 1:
        raise RuntimeError("Existing prediction table has duplicate (patient_id, encounter_id) pairs")
    return row["pairs"]


def insert_new_patient_predictions(spark, target_name, source, staged, prior=None):
    view = "careflow_new_intake_predictions"
    if prior is None and not spark.catalog.tableExists(target_name):
        source.createOrReplaceTempView(view)
        spark.sql(f"CREATE TABLE {target_name} USING DELTA AS SELECT * FROM {view}")
        prior, inserted = 0, staged
    else:
        target_columns = set(spark.table(target_name).columns)
        source_columns = set(source.columns)
        if target_columns != source_columns:
            raise RuntimeError(
                f"Prediction target schema does not match source; "
                f"target_only={sorted(target_columns - source_columns)}, "
                f"source_only={sorted(source_columns - target_columns)}"
            )
        if prior is None:
            prior = intake_history_count(spark, target_name)
        source.createOrReplaceTempView(view)
        inserted = merge_prediction_rows(spark, target_name, view, encounter_keys, staged)

    # Reuse this readback as the next batch's baseline. This detects count
    # changes and duplicate keys but cannot lock out another session.
    current = intake_history_count(spark, target_name)
    if current != prior + inserted:
        raise RuntimeError("Intake history changed unexpectedly during scoring. Reconcile before retrying.")
    return inserted, current


intake_scored = 0
intake_committed = 0
intake_history_rows = None
for batch_index in range(max_scoring_batches):
    selected = select_intake_keys(remaining_intake_keys(), replay_run_id, max_local_rows).select(*encounter_keys)
    new_encounter_count = selected.count()
    if new_encounter_count:
        score_src = intake_facts.join(selected, encounter_keys, "inner")
        score_rows = score_src.select(*encounter_keys, "intake_event_id", F.col("triage_ts").alias("feature_snapshot_ts"),
                                      F.col("_ingest_ts").alias("feature_inputs_ingested_at"), *features).limit(max_local_rows + 1)
        score_pdf = score_rows.toPandas()
        ensure_current_patient_coverage(score_pdf, new_encounter_count)
        updates = lineage_predictions(score_pdf, score_rows.schema)
        intake_scored += len(score_pdf)
        inserted, intake_history_rows = insert_new_patient_predictions(
            spark, prediction_table, updates, len(score_pdf), intake_history_rows)
        intake_committed += inserted
        print(f"Intake batch {batch_index + 1}: scored={len(score_pdf)}, inserted={inserted}")
    if new_encounter_count < max_local_rows:
        break

remaining = remaining_intake_keys()
if replay_run_id and remaining.where(F.col("patient_id").startswith(f"P{replay_run_id}-")).limit(1).count():
    raise RuntimeError("The scheduled replay cohort still has unscored current encounters")
historical_pending = remaining.count()
current_pending = remaining.join(current_keys, encounter_keys, "left_semi").count()
dbutils.jobs.taskValues.set(key="historical_intake_pending", value=historical_pending)
dbutils.jobs.taskValues.set(key="current_intake_pending", value=current_pending)
has_backlog = historical_pending > 0
dbutils.jobs.taskValues.set(key="intake_predictions_scored", value=intake_scored)
dbutils.jobs.taskValues.set(key="intake_predictions_committed", value=intake_committed)
print(f"Intake predictions scored: {intake_scored}, inserted: {intake_committed}, pending: {historical_pending}")
dbutils.jobs.taskValues.set(key="intake_backlog", value=str(has_backlog).lower())

# First-install completion: 03_create_views defers the prediction-dependent
# views while triage_predictions does not exist yet (fresh install). Now that
# predictions are persisted, (re)create them here so a brand-new installation
# becomes fully usable after ONE execution of the daily job. CREATE OR REPLACE
# keeps the definitions identical to 03_create_views on every subsequent run.
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {catalog}.{schema}.triage_model_quality
    COMMENT 'Synthetic intake agreement on unique encounter pairs, including training encounters.'
    AS WITH predictions AS (
      SELECT patient_id, encounter_id, max(predicted_triage_acuity) AS predicted_triage_acuity
      FROM {prediction_table} WHERE patient_id = trim(patient_id) AND length(patient_id) > 0
        AND encounter_id = trim(encounter_id) AND length(encounter_id) > 0
      GROUP BY patient_id, encounter_id
      HAVING count(predicted_triage_acuity) = count(*) AND count(*) = 1
         AND max(predicted_triage_acuity) IN (1,2,3,4,5)
    ), labels AS (
      SELECT patient_id, encounter_id, max(triage_acuity) AS triage_acuity
      FROM {source_table} WHERE patient_id = trim(patient_id) AND length(patient_id) > 0
        AND encounter_id = trim(encounter_id) AND length(encounter_id) > 0
      GROUP BY patient_id, encounter_id
      HAVING count(triage_acuity) = count(*) AND count(*) = 1
         AND max(triage_acuity) IN (1,2,3,4,5)
    )
    SELECT p.patient_id, p.predicted_triage_acuity, t.triage_acuity AS actual_triage_acuity,
           CAST(p.predicted_triage_acuity = t.triage_acuity AS INT) AS correct, p.encounter_id
    FROM predictions p JOIN labels t
      ON p.patient_id = t.patient_id AND p.encounter_id = t.encounter_id
    """
)
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {catalog}.{schema}.triage_predictions_current
    COMMENT 'Predictions matching each patient current encounter in Patient 360; obsolete outcomes from earlier encounters are excluded. Historical agreement: see triage_model_quality.'
    AS WITH verified_predictions AS (
      SELECT patient_id, encounter_id, max(predicted_triage_acuity) AS predicted_triage_acuity
      FROM {prediction_table}
      WHERE patient_id = trim(patient_id) AND length(patient_id) > 0
        AND encounter_id = trim(encounter_id) AND length(encounter_id) > 0
      GROUP BY patient_id, encounter_id
      HAVING count(*) = 1 AND max(predicted_triage_acuity) IN (1,2,3,4,5)
    ), verified_patients AS (
      SELECT trim(patient_id) AS patient_id, max(encounter_id) AS encounter_id, max(triage_acuity) AS triage_acuity
      FROM {current_patient_table}
      WHERE length(trim(patient_id)) > 0
      GROUP BY trim(patient_id)
      HAVING count(*) = 1 AND max(triage_acuity) IN (1,2,3,4,5)
        AND max(patient_id) = trim(max(patient_id))
        AND max(encounter_id) = trim(max(encounter_id)) AND length(max(encounter_id)) > 0
    )
    SELECT p.patient_id, p.encounter_id, p.predicted_triage_acuity,
           t.triage_acuity AS actual_triage_acuity,
           CAST(p.predicted_triage_acuity = t.triage_acuity AS INT) AS correct
    FROM verified_predictions p JOIN verified_patients t
      ON p.patient_id = t.patient_id AND p.encounter_id = t.encounter_id
    """
)
print(f"Model analytics views refreshed in {catalog}.{schema}")
# Score every identifiable vital revision, including late events that remain
# in Bronze. Legacy timestamp-only predictions keep their original lineage.
history_table = f"{catalog}.{schema}.triage_vital_prediction_history"
revision_keys = [*encounter_keys, "vital_event_id"]


def vital_revision_queries(table):
    keys = ", ".join([*encounter_keys, "event_id"])
    measurements = ", ".join(measurement_features)
    payload = f"event_ts, {measurements}, fall_detected, source"
    missing_keys = " OR ".join(f"{key} IS NULL OR TRIM({key}) = ''" for key in (*encounter_keys, "event_id"))
    eligible = f"event_ts <= _ingest_ts + INTERVAL 5 MINUTES AND NOT ({missing_keys})"
    payloads = f"SELECT DISTINCT {keys}, {payload} FROM {table} WHERE {eligible}"
    conflicts = f"SELECT {keys} FROM ({payloads}) AS payloads GROUP BY {keys} HAVING COUNT(*) > 1"
    integrity = f"""
        SELECT (SELECT COUNT(*) FROM {table} WHERE {missing_keys}) AS invalid_keys,
               (SELECT COUNT(*) FROM ({conflicts}) AS conflicts) AS conflicting_keys
    """
    feature_aliases = ", ".join(f"{feature} AS vital_{feature}" for feature in measurement_features)
    canonical = f"""
        WITH conflicts AS ({conflicts}), ranked AS (
            SELECT {keys}, event_ts, _ingest_ts, {measurements},
                   ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY _ingest_ts, _source_file, event_ts) AS ordinal
            FROM {table} AS bronze
            WHERE {eligible} AND NOT EXISTS (
                SELECT 1 FROM conflicts
                WHERE conflicts.patient_id = bronze.patient_id AND conflicts.encounter_id = bronze.encounter_id
                  AND conflicts.event_id = bronze.event_id
            )
        )
        SELECT patient_id, encounter_id, event_id AS vital_event_id, event_ts AS latest_vital_ts,
               _ingest_ts, {feature_aliases}
        FROM ranked WHERE ordinal = 1
    """
    return integrity, canonical


def vital_history_integrity_query(table):
    keys = ", ".join(revision_keys)
    invalid = " OR ".join(f"{key} IS NULL OR TRIM({key}) = ''" for key in revision_keys)
    return f"""
        WITH keyed AS (SELECT {keys} FROM {table} WHERE vital_event_id IS NOT NULL)
        SELECT COUNT(CASE WHEN {invalid} THEN 1 END) AS invalid_keys,
               COUNT(*) AS existing_keyed_rows,
               (SELECT COUNT(*) FROM (SELECT {keys} FROM keyed GROUP BY {keys} HAVING COUNT(*) > 1) AS duplicates)
                 AS duplicate_keys
        FROM keyed
    """


def reconcile_vital_history(spark, table, expected_keyed_rows):
    """Detect interference up to this readback. The job still requires a single writer."""
    current = spark.sql(vital_history_integrity_query(table)).first()
    if (current is None or current["invalid_keys"] != 0 or current["duplicate_keys"] != 0
            or current["existing_keyed_rows"] != expected_keyed_rows):
        raise RuntimeError("Vital history changed unexpectedly during scoring. Reconcile before retrying.")


def write_vital_revision_batch(spark, history_table, source, staged):
    view = "careflow_new_vital_revisions"
    source.createOrReplaceTempView(view)
    if not spark.catalog.tableExists(history_table):
        spark.sql(f"CREATE TABLE {history_table} USING DELTA AS SELECT * FROM {view}")
        committed = spark.table(history_table).count()
        if committed != staged:
            raise RuntimeError("Unexpected vital history table creation row count")
        return committed
    return merge_prediction_rows(spark, history_table, view, revision_keys, staged)


measurement_features = [
    "heart_rate", "spo2", "systolic_bp", "diastolic_bp", "temperature_c", "respiratory_rate",
]
integrity_query, eligible_query = vital_revision_queries(f"{catalog}.{pipeline_schema}.bronze_vitals")
source_integrity = spark.sql(integrity_query).first()
dbutils.jobs.taskValues.set(key="vital_revision_invalid_source_keys", value=source_integrity["invalid_keys"])
dbutils.jobs.taskValues.set(key="vital_revision_conflicting_source_keys", value=source_integrity["conflicting_keys"])
if source_integrity["conflicting_keys"]:
    raise RuntimeError(f"Conflicting Bronze vital revision keys: {source_integrity['conflicting_keys']}")
previous_keyed_rows = 0
if spark.catalog.tableExists(history_table):
    required = {"scoring_job_run_id": "STRING", "vital_event_id": "STRING", "raw_max_probability": "DOUBLE",
                "feature_snapshot_ts": "TIMESTAMP", "intake_event_id": "STRING", "feature_inputs_ingested_at": "TIMESTAMP"}
    missing = [f"{key} {typ}" for key,typ in required.items() if key not in spark.table(history_table).columns]
    if missing:
        spark.sql(f"ALTER TABLE {history_table} ADD COLUMNS ({', '.join(missing)})")
    history_integrity = spark.sql(vital_history_integrity_query(history_table)).first()
    if history_integrity["invalid_keys"] or history_integrity["duplicate_keys"]:
        raise RuntimeError("Vital prediction history contains invalid or duplicate event keys")
    previous_keyed_rows = history_integrity["existing_keyed_rows"]

revision_intake = intake_facts.select(*encounter_keys, "intake_event_id", "triage_ts",
                                     F.col("_ingest_ts").alias("intake_ingested_at"), *features)
vital_events = spark.sql(eligible_query).join(revision_intake, encounter_keys, "inner")
for feature in measurement_features:
    vital_events = vital_events.withColumn(feature, F.coalesce(F.col(f"vital_{feature}"), F.col(feature)))
vital_events = vital_events.withColumn("shock_index", F.try_divide(F.col("heart_rate"), F.col("systolic_bp")))


def remaining_vital_revisions():
    if spark.catalog.tableExists(history_table):
        return vital_events.join(
            spark.table(history_table).select(*revision_keys), revision_keys, "left_anti",
        )
    return vital_events


revision_staged = 0
revision_scored = 0
revision_committed = 0
for batch_index in range(max_scoring_batches):
    revision_rows = (
        remaining_vital_revisions()
        .orderBy(F.col("_ingest_ts").asc_nulls_last(), "latest_vital_ts", *revision_keys)
        .limit(max_local_rows)
        .select(*revision_keys, "intake_event_id", "latest_vital_ts",
                F.expr("greatest(triage_ts, latest_vital_ts)").alias("feature_snapshot_ts"),
                F.expr("CASE WHEN intake_ingested_at IS NOT NULL THEN greatest(intake_ingested_at, _ingest_ts) END")
                 .alias("feature_inputs_ingested_at"),
                *features)
    )
    batch = revision_rows.toPandas()
    if batch.empty:
        break
    if batch.duplicated(revision_keys).any():
        raise RuntimeError("Duplicate vital-event keys in scoring input")
    revision_staged += len(batch)
    updates = lineage_predictions(batch, revision_rows.schema)
    revision_scored += len(batch)
    revision_committed += write_vital_revision_batch(spark, history_table, updates, len(batch))
    if len(batch) < max_local_rows:
        break
if revision_staged:
    reconcile_vital_history(spark, history_table, previous_keyed_rows + revision_committed)
deferred_revisions = remaining_vital_revisions().count()
dbutils.jobs.taskValues.set(key="vital_history_existing_keyed_rows", value=previous_keyed_rows)
dbutils.jobs.taskValues.set(key="vital_revisions_staged", value=revision_staged)
dbutils.jobs.taskValues.set(key="vital_revisions_scored", value=revision_scored)
dbutils.jobs.taskValues.set(key="vital_revisions_committed", value=revision_committed)
dbutils.jobs.taskValues.set(key="vital_revisions_deferred", value=deferred_revisions)
print(f"Vital history keyed rows before scoring: {previous_keyed_rows}. "
      f"Staged: {revision_staged}, scored: {revision_scored}, inserted: {revision_committed}, "
      f"deferred: {deferred_revisions}")

# Compare recent synthetic intake with the preceding three weeks, retaining
# each window's sample size. Legacy rows have unknown score times and lineage.
numeric_stack = ",".join(f"'{name}', double({name})" for name in numeric)
spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.{schema}.triage_feature_monitor AS
WITH values_by_feature AS (
  SELECT feature_snapshot_ts, model_version,
         stack({len(numeric)},{numeric_stack}) AS (feature,value)
  FROM {prediction_table} WHERE feature_snapshot_ts >= current_timestamp() - INTERVAL 28 DAYS
    AND feature_snapshot_ts <= current_timestamp()
), limits(feature,low,high) AS (
  VALUES ('age',0,120),('systolic_bp',20,300),('diastolic_bp',10,200),('heart_rate',20,250),
    ('respiratory_rate',1,100),('temperature_c',25,45),('spo2',0,100),('gcs_total',3,15),
    ('pain_score',0,10),('num_prior_visits',0,1000),('arrival_hour',0,23),('shock_index',0,10)
), features AS (
  SELECT v.feature,feature_snapshot_ts, value AS raw_value,
         CASE WHEN NOT isnan(value) AND value BETWEEN low AND high THEN value END AS value
  FROM values_by_feature v JOIN limits l ON v.feature=l.feature
), stats AS (
  SELECT feature,count_if(raw_value IS NULL OR isnan(raw_value)) AS missing_or_nan,
         count_if(raw_value IS NOT NULL AND NOT isnan(raw_value) AND value IS NULL) AS outside_demo_range,
         count_if(feature_snapshot_ts >= current_timestamp()-INTERVAL 7 DAYS AND value IS NOT NULL) AS recent_n,
         count_if(feature_snapshot_ts < current_timestamp()-INTERVAL 7 DAYS AND value IS NOT NULL) AS reference_n,
         avg(value) FILTER (WHERE feature_snapshot_ts >= current_timestamp()-INTERVAL 7 DAYS) AS recent_mean,
         avg(value) FILTER (WHERE feature_snapshot_ts < current_timestamp()-INTERVAL 7 DAYS) AS reference_mean,
         stddev_samp(value) FILTER (WHERE feature_snapshot_ts < current_timestamp()-INTERVAL 7 DAYS) AS reference_sd
  FROM features GROUP BY feature
)
SELECT *, 'ALL_INTAKE' AS comparison_scope,
       CASE WHEN recent_n >= 50 AND reference_n >= 50 AND reference_sd > 0
            THEN try_divide(recent_mean-reference_mean,reference_sd) END AS standardized_mean_shift,
       CASE WHEN reference_n < 50 THEN 'INSUFFICIENT_REFERENCE'
            WHEN recent_n < 50 THEN 'INSUFFICIENT_RECENT'
            WHEN reference_sd IS NULL OR reference_sd <= 0 THEN 'CONSTANT_REFERENCE'
            WHEN abs(try_divide(recent_mean-reference_mean,reference_sd)) >= 0.5 THEN 'REVIEW_SHIFT'
            ELSE 'WITHIN_REVIEW_THRESHOLD' END AS drift_status
FROM stats
""")
spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.{schema}.triage_version_agreement AS
WITH lineage AS (
  SELECT patient_id, encounter_id, max(model_version) AS model_version, max(model_run_id) AS model_run_id
  FROM {prediction_table} GROUP BY patient_id, encounter_id
  HAVING count(*) = 1
)
SELECT coalesce(p.model_version,'unknown legacy') AS model_version, count(*) AS scored_encounters,
       CASE WHEN CAST(p.model_version AS STRING) RLIKE '^[1-9][0-9]{{0,18}}$'
              AND length(trim(p.model_run_id)) > 0 AND p.model_run_id = trim(p.model_run_id)
            THEN 100.0 * avg(q.correct) END AS agreement_pct, p.model_run_id
FROM lineage p JOIN {catalog}.{schema}.triage_model_quality q USING(patient_id,encounter_id)
GROUP BY p.model_version, p.model_run_id
""")


# Stratification preserves model-version changes and population shifts as separate dimensions.
spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.{schema}.triage_output_distribution AS
WITH observations AS (
 SELECT DISTINCT patient_id, encounter_id, feature_snapshot_ts, model_version, model_run_id,
        arrival_mode, sex, predicted_triage_acuity,
        CASE WHEN NOT isnan(raw_max_probability) AND raw_max_probability BETWEEN 0 AND 1
             THEN raw_max_probability END AS confidence
 FROM {prediction_table}
 WHERE feature_snapshot_ts <= current_timestamp()
   AND length(trim(patient_id)) > 0 AND length(trim(encounter_id)) > 0
), keyed AS (
 SELECT *, count(*) OVER (PARTITION BY patient_id, encounter_id) AS observations_per_encounter
 FROM observations
), grouped AS (
 SELECT date(feature_snapshot_ts) AS feature_date,model_version,model_run_id,arrival_mode,sex,predicted_triage_acuity,
        count(*) AS encounters, count_if(confidence IS NULL) AS unknown_confidence,
        avg(confidence) AS mean_uncalibrated_probability
 FROM keyed WHERE observations_per_encounter = 1 AND predicted_triage_acuity IN (1,2,3,4,5)
 GROUP BY ALL)
SELECT *, try_divide(encounters,sum(encounters) OVER
 (PARTITION BY feature_date,model_version,model_run_id,arrival_mode,sex)) AS predicted_class_share
FROM grouped
""")
