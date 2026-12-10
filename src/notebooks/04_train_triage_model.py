# Databricks notebook source
# MAGIC %md
# MAGIC # MLflow triage model
# MAGIC Portfolio-only multiclass model trained on synthetic/public data. This is **not** a clinically validated model.

# COMMAND ----------

import re
from datetime import datetime, timezone
import mlflow
import mlflow.sklearn
import pandas as pd
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.metrics import accuracy_score, balanced_accuracy_score, f1_score, precision_score, recall_score
from sklearn.model_selection import GroupShuffleSplit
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

catalog = widget("catalog", spark.sql("SELECT current_catalog() AS c").first()["c"])
schema = widget("schema", "careflow360_gold")
experiment_path = widget("experiment_path", f"/Workspace/Users/{spark.sql('SELECT current_user() AS u').first()['u']}/careflow360/triage_experiment")
model_name = widget("model_name", "triage_acuity_model")
for label, identifier in (("catalog", catalog), ("schema", schema), ("model_name", model_name)):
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

df = (
    spark.table(source_table)
    .select("patient_id", "encounter_id", "triage_acuity", *features)
    .dropna(subset=["triage_acuity", "patient_id", "encounter_id"])
)
# A deterministic, quota-bounded sample prevents the pandas driver from
# exhausting Free Edition as the number of synthetic encounters grows.
# xxhash64 balances old and new patient encounters; do not use an unseeded
# take()/limit() as a substitute for a stable sampling order.
max_local_rows = int(widget("max_local_rows", "4000"))
if max_local_rows < 100 or max_local_rows > 4000:
    raise ValueError("max_local_rows must be between 100 and 4000 in Free Edition")
# Split by *patient*, not encounter: legacy synthetic history has
# multiple encounters for each patient and a row split inflates metrics.
def split_patient_holdout(features_df, labels, patient_ids):
    splitter = GroupShuffleSplit(n_splits=1, test_size=0.25, random_state=42)
    train_idx, test_idx = next(splitter.split(features_df, labels, groups=patient_ids))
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

mlflow.set_experiment(experiment_path)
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
        if error_code == "INVALID_PARAMETER_VALUE" and alias in str(exc):
            # Some registry backends surface a missing alias this way.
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
    return {
        "f1_macro": float(f1_score(y_test, preds, average="macro", zero_division=0)),
        "balanced_accuracy": float(balanced_accuracy_score(y_test, preds)),
    }


def candidate_wins_same_holdout(candidate_metrics, champion_metrics):
    """Promotion gate: the candidate must meet or beat the incumbent on BOTH
    decision metrics, computed on the SAME holdout rows. The majority-class
    baseline gate has already been enforced upstream in this run."""
    return (
        candidate_metrics["f1_macro"] >= champion_metrics["f1_macro"]
        and candidate_metrics["balanced_accuracy"] >= champion_metrics["balanced_accuracy"]
        and (candidate_metrics["f1_macro"] > champion_metrics["f1_macro"]
             or candidate_metrics["balanced_accuracy"] > champion_metrics["balanced_accuracy"])
    )


def train_candidate(champion_version):
    candidates = (
        df.orderBy(F.xxhash64("patient_id", "encounter_id"))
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

    X_train, X_test, y_train, y_test, train_groups, test_groups = (
        split_patient_holdout(X, y, pdf["patient_id"])
    )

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


    with mlflow.start_run(run_name="careflow360-random-forest") as run:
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
            "train_test_strategy": "patient_group_shuffle_split",
            "sampling_strategy": "stable_xxhash64_cap",
            "max_local_rows": max_local_rows,
            "n_jobs": 2,
            "data_classification": "synthetic_or_public",
            "clinical_use": "prohibited_demo_only",
            "release_gate": "majority_baseline_then_same_holdout_champion_comparison",
        })
        mlflow.log_metrics(metrics)
        if not beats_majority_baseline(metrics):
            if champion_version is None:
                raise RuntimeError("Bootstrap candidate failed the majority baseline")
            mlflow.set_tag("release_decision", "retained_champion_baseline")
            return champion_version
        candidate_metrics = {k: metrics[k] for k in ("f1_macro", "balanced_accuracy")}
        if champion_version is not None:
            champion_metrics = evaluate_version_on_holdout(
                f"models:/{full_model_name}/{champion_version.version}", X_test, y_test
            )
            if not candidate_wins_same_holdout(candidate_metrics, champion_metrics):
                mlflow.set_tag("release_decision", "retained_champion_holdout")
                return champion_version
        mlflow.sklearn.log_model(
            sk_model=pipeline,
            artifact_path="model",
            input_example=X_train.head(5),
        )
        run_id = run.info.run_id

        return release_candidate_or_keep_incumbent(champion_version, run_id, X_test, pred)


def register_verified_candidate(run_id, X_test, pred):
    registered = mlflow.register_model(f"runs:/{run_id}/model", full_model_name)
    # Read back the exact Unity Catalog artifact before changing the alias.
    exact = client.get_model_version(full_model_name, registered.version)
    if exact.status != "READY" or exact.run_id != run_id:
        raise RuntimeError("Registered artifact has unexpected readiness or run lineage")
    verified = mlflow.sklearn.load_model(f"models:/{full_model_name}/{registered.version}")
    if list(verified.predict(X_test)) != list(pred):
        raise RuntimeError("Registered candidate predictions differ from the validated artifact")
    client.set_registered_model_alias(full_model_name, "Champion", registered.version)
    return exact

def release_candidate_or_keep_incumbent(champion_version, run_id, X_test, predictions):
    try:
        return register_verified_candidate(run_id, X_test, predictions)
    except (MlflowException, RuntimeError) as error:
        if champion_version is None:
            raise
        observed = find_champion_version(client, full_model_name)
        if (observed is None or observed.version != champion_version.version
                or observed.run_id != champion_version.run_id or observed.status != "READY"):
            raise
        mlflow.set_tag("release_decision", "retained_champion_registry_unverified")
        mlflow.set_tag("release_error_type", type(error).__name__)
        print(f"Candidate registry verification failed. Using verified incumbent version {observed.version}.")
        return observed


client = MlflowClient()
champion_version = find_champion_version(client, full_model_name)
mode = widget("training_mode", "weekly")
if mode not in {"weekly", "force", "inference"}:
    raise ValueError("training_mode must be weekly, force or inference")
if champion_version is None and mode == "inference":
    raise RuntimeError("Inference requires an existing Champion")
if champion_version is None or mode == "force" or (mode == "weekly" and datetime.now(timezone.utc).weekday() == 6):
    champion_version = train_candidate(champion_version)
approved_version = str(champion_version.version)
approved_run_id = champion_version.run_id
if not approved_run_id:
    raise RuntimeError("Champion is missing its originating MLflow run ID")
approved_pipeline = mlflow.sklearn.load_model(f"models:/{full_model_name}/{approved_version}")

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
    if scored.duplicated(["patient_id", "encounter_id"]).any():
        raise RuntimeError("Scoring rows contain duplicate current patient encounters")


current_keys = (
    spark.table(current_patient_table)
    .select("patient_id", "encounter_id")
    .dropDuplicates()
)
# Only unseen (patient_id, encounter_id) pairs need a prediction: the table
# is append-only, and a RETURNING patient's current encounter is new even
# though the patient was already scored for an earlier encounter. Do not
# bring 600, 20,000, or more already-scored encounters back to pandas.
if spark.catalog.tableExists(prediction_table):
    existing_columns = set(spark.table(prediction_table).columns)
    lineage = {"model_version": "STRING", "model_run_id": "STRING", "scored_at": "TIMESTAMP"}
    additions = [f"{k} {v}" for k, v in lineage.items() if k not in existing_columns]
    if additions:
        spark.sql(f"ALTER TABLE {prediction_table} ADD COLUMNS ({', '.join(additions)})")
    existing_pairs = (
        spark.table(prediction_table).select("patient_id", "encounter_id").dropDuplicates()
    )
    new_keys = current_keys.join(
        existing_pairs, ["patient_id", "encounter_id"], "left_anti"
    )
else:
    new_keys = current_keys
new_encounter_count = new_keys.count()
print(f"Previously unscored current encounters: {new_encounter_count}")
if new_encounter_count > max_local_rows:
    raise RuntimeError(
        f"{new_encounter_count} unscored current encounters exceed max_local_rows="
        f"{max_local_rows}; score in smaller batches instead of unbounded collection."
    )
if new_encounter_count:
    # Join by both patient and encounter, so legacy historical encounters
    # are never mistaken for the patient's current episode.
    score_src = df.join(new_keys, ["patient_id", "encounter_id"], "inner")
    score_pdf = (
        score_src.select("patient_id", "encounter_id", *features)
        .limit(max_local_rows + 1).toPandas()
    )
    ensure_current_patient_coverage(score_pdf, new_encounter_count)
    # Score with the APPROVED model version selected by the release gate
    # above (the incumbent Champion when the candidate was rejected), never
    # with a rejected or unevaluated candidate pipeline.
    score_pdf["predicted_triage_acuity"] = (
        approved_pipeline.predict(score_pdf[features]).astype(int)
    )
    score_sdf = (spark.createDataFrame(score_pdf)
                 .withColumn("model_version", F.lit(approved_version))
                 .withColumn("model_run_id", F.lit(approved_run_id))
                 .withColumn("scored_at", F.current_timestamp()))
else:
    print("Idempotent scoring: no previously unseen patients; existing predictions preserved.")

# The deployed triage_predictions Delta table may have appendOnly enabled.
# Never overwrite or delete existing predictions. Insert-only MERGE at
# (patient_id, encounter_id) grain is idempotent: matched pairs stay put and
# a returning patient's new encounter is appended, preserving history.
from delta.tables import DeltaTable


def insert_new_patient_predictions(spark, target_name, source):
    if not spark.catalog.tableExists(target_name):
        source.createOrReplaceTempView("careflow_new_intake_predictions")
        spark.sql(f"CREATE TABLE {target_name} USING DELTA AS SELECT * FROM careflow_new_intake_predictions")
        return "created"
    target = spark.table(target_name)
    target_columns = set(target.columns)
    source_columns = set(source.columns)
    if target_columns != source_columns:
        raise RuntimeError(
            f"Prediction target schema does not match source; "
            f"target_only={sorted(target_columns - source_columns)}, "
            f"source_only={sorted(source_columns - target_columns)}"
        )
    dup = (
        target.groupBy("patient_id", "encounter_id").count()
        .where(F.col("count") > 1)
        .limit(1).count()
    )
    if dup:
        raise RuntimeError("Existing prediction table has duplicate (patient_id, encounter_id) pairs")
    (DeltaTable.forName(spark, target_name).alias("target")
        .merge(source.alias("new"), "target.patient_id = new.patient_id AND target.encounter_id = new.encounter_id")
        .whenNotMatchedInsertAll()
        .execute())
    return "insert_only_merge"


if new_encounter_count:
    write_mode = insert_new_patient_predictions(spark, prediction_table, score_sdf)
    print(f"Prediction table {prediction_table}: {write_mode}; new encounters={new_encounter_count}")
else:
    print(f"Prediction table {prediction_table}: unchanged (no unseen current encounters)")
print("Existing predictions are preserved; only previously unseen patient encounters are inserted.")

# First-install completion: 03_create_views defers the prediction-dependent
# views while triage_predictions does not exist yet (fresh install). Now that
# predictions are persisted, (re)create them here so a brand-new installation
# becomes fully usable after ONE execution of the daily job. CREATE OR REPLACE
# keeps the definitions identical to 03_create_views on every subsequent run.
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {catalog}.{schema}.triage_model_quality
    COMMENT 'Per-patient predicted vs actual triage acuity agreement for the live model. Includes in-sample patients; run notebook 09 for holdout-only evaluation.'
    AS SELECT p.patient_id,
              p.predicted_triage_acuity,
              t.triage_acuity AS actual_triage_acuity,
              CAST(p.predicted_triage_acuity = t.triage_acuity AS INT) AS correct
    FROM {catalog}.{schema}.triage_predictions p
    JOIN {catalog}.{schema}.triage_training t
      ON p.patient_id = t.patient_id AND p.encounter_id = t.encounter_id
    """
)
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {catalog}.{schema}.triage_predictions_current
    COMMENT 'Predictions matching each patient current encounter in Patient 360; obsolete outcomes from earlier encounters are excluded. Historical agreement: see triage_model_quality.'
    AS SELECT
              p.patient_id,
              p.encounter_id,
              p.predicted_triage_acuity,
              t.triage_acuity AS actual_triage_acuity,
              CAST(p.predicted_triage_acuity = t.triage_acuity AS INT) AS correct
    FROM {catalog}.{schema}.triage_predictions p
    JOIN {catalog}.{schema}.patient_360 t
      ON p.patient_id = t.patient_id AND p.encounter_id = t.encounter_id
    """
)
print(f"Model analytics views refreshed in {catalog}.{schema}")
# Track the latest observed vital revision independently of the immutable intake
# prediction. Keep one row per observed (patient, encounter, vital timestamp).
# Older revisions missed between daily runs are not reconstructed.
history_table = f"{catalog}.{schema}.triage_vital_prediction_history"
observations = spark.table(current_patient_table).where(F.col("latest_vital_ts").isNotNull())
revision_keys = ["patient_id", "encounter_id", "latest_vital_ts"]
if spark.catalog.tableExists(history_table):
    observations = observations.join(spark.table(history_table).select(*revision_keys), revision_keys, "left_anti")
observations = observations.select(*revision_keys, *[
    "latest_heart_rate", "latest_spo2", "latest_systolic_bp", "latest_diastolic_bp", "latest_temperature_c"
]).join(df, ["patient_id", "encounter_id"])
for feature in ["heart_rate", "spo2", "systolic_bp", "diastolic_bp", "temperature_c"]:
    observations = observations.withColumn(feature, F.coalesce(F.col("latest_" + feature), F.col(feature)))
observations = observations.withColumn("shock_index", F.try_divide(F.col("heart_rate"), F.col("systolic_bp")))
revision_batch = (observations.select(*revision_keys, *features)
                  .orderBy("latest_vital_ts", "patient_id", "encounter_id")
                  .limit(max_local_rows).toPandas())
if not revision_batch.empty:
    if revision_batch.duplicated(revision_keys).any():
        raise RuntimeError("Duplicate vital revisions in scoring input")
    revision_batch["predicted_triage_acuity"] = approved_pipeline.predict(revision_batch[features]).astype(int)
    updates = (spark.createDataFrame(revision_batch)
               .withColumn("model_version", F.lit(approved_version))
               .withColumn("model_run_id", F.lit(approved_run_id))
               .withColumn("scored_at", F.current_timestamp()))
    if spark.catalog.tableExists(history_table):
        equality = " AND ".join(f"t.{k} = s.{k}" for k in revision_keys)
        (DeltaTable.forName(spark, history_table).alias("t").merge(updates.alias("s"), equality)
         .whenNotMatchedInsertAll().execute())
    else:
        updates.createOrReplaceTempView("careflow_new_vital_revisions")
        spark.sql(f"CREATE TABLE {history_table} USING DELTA AS SELECT * FROM careflow_new_vital_revisions")

# Compare recent synthetic intake with the preceding three weeks, retaining
# each window's sample size. Legacy rows have unknown score times and lineage.
spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.{schema}.triage_feature_monitor AS
WITH features AS (
  SELECT scored_at, model_version,
         stack(4,'heart_rate',double(heart_rate),'systolic_bp',double(systolic_bp),
                 'spo2',double(spo2),'predicted_class',double(predicted_triage_acuity)) AS (feature,value)
  FROM {prediction_table} WHERE scored_at >= current_timestamp() - INTERVAL 28 DAYS
), stats AS (
  SELECT feature,count_if(scored_at >= current_timestamp()-INTERVAL 7 DAYS AND value IS NOT NULL) AS recent_n,
         count_if(scored_at < current_timestamp()-INTERVAL 7 DAYS AND value IS NOT NULL) AS reference_n,
         avg(value) FILTER (WHERE scored_at >= current_timestamp()-INTERVAL 7 DAYS) AS recent_mean,
         avg(value) FILTER (WHERE scored_at < current_timestamp()-INTERVAL 7 DAYS) AS reference_mean,
         stddev_samp(value) FILTER (WHERE scored_at < current_timestamp()-INTERVAL 7 DAYS) AS reference_sd
  FROM features GROUP BY feature
)
SELECT *,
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
SELECT coalesce(p.model_version,'unknown legacy') AS model_version, count(*) AS scored_encounters,
       100.0*avg(int(p.predicted_triage_acuity=t.triage_acuity)) AS agreement_pct
FROM {prediction_table} p JOIN {source_table} t USING(patient_id,encounter_id)
GROUP BY p.model_version
""")
