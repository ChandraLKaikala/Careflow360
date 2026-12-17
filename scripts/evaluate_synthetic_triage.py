"""Evaluate fresh synthetic patients and test promotion in a temporary MLflow registry."""
import argparse
import ast
import json
import numpy as np
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
import math
import hashlib
import os
import re
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import mlflow
import mlflow.sklearn
import pandas as pd
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature
from sklearn.base import clone
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier, ExtraTreesClassifier
from sklearn.impute import SimpleImputer
from sklearn.metrics import accuracy_score, balanced_accuracy_score, f1_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
from test_end_to_end_contracts import FakeDbutils, FakeFs, FakeSpark, GENERATOR, event_rows, execute_code


def cohort(name, size, with_vitals=False):
    storage = FakeFs()
    settings = {"run_id": name, "num_patients": str(size), "num_batches": "5"}
    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            fixed = cls(2026, 11, 14, 9, 0, tzinfo=timezone.utc)
            return fixed.astimezone(tz) if tz else fixed.replace(tzinfo=None)
    with patch("datetime.datetime", FixedClock):
        execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, storage))
    rows = pd.DataFrame(event_rows(storage, "triage"))
    rows["shock_index"] = rows["heart_rate"] / rows["systolic_bp"]
    return (rows,pd.DataFrame(event_rows(storage,"vitals"))) if with_vitals else rows


def production_contract(model_source=None):
    path = ROOT / "src/notebooks/04_train_triage_model.py"
    tree = ast.parse(model_source if model_source is not None else path.read_text(encoding="utf-8"))
    train = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                 and node.name == "train_candidate")
    top = {"numeric", "categorical", "features"}
    model = {"numeric_pipe", "categorical_pipe", "preprocessor", "model", "pipeline"}
    helpers = {"beats_majority_baseline", "candidate_wins_same_holdout",
               "find_champion_version", "find_registered_release", "register_verified_candidate",
               "training_release_manifest", "verify_incumbent_inference"}
    selected = [
        node for node in tree.body
        if (isinstance(node, ast.FunctionDef) and node.name in helpers)
        or (isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id in top)
    ] + [
        node for node in train.body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id in model
    ]
    scope = globals().copy()
    scope["model_code_revision"] = hashlib.sha256(
        model_source.encode("utf-8") if model_source is not None else path.read_bytes()).hexdigest()
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(path), "exec"), scope)
    return scope


def verified_probability_evidence(model, features):
    """Do not publish uncertainty or registry evidence from invalid probability outputs."""
    classes = np.asarray(model.classes_)
    predictions = np.asarray(model.predict(features))
    probabilities = np.asarray(model.predict_proba(features), dtype=float)
    if (classes.shape != (5,) or set(classes.tolist()) != {1, 2, 3, 4, 5}
            or predictions.shape != (len(features),)
            or probabilities.shape != (len(features), 5)
            or not np.isfinite(probabilities).all()
            or np.any((probabilities < 0) | (probabilities > 1))
            or not np.allclose(probabilities.sum(axis=1), 1.0, rtol=0, atol=1e-8)
            or not np.array_equal(classes[probabilities.argmax(axis=1)], predictions)):
        raise ValueError("Synthetic benchmark model returned invalid class/probability evidence")
    return predictions, probabilities


def metrics(labels, predictions):
    return {
        "accuracy": float(accuracy_score(labels, predictions)),
        "balanced_accuracy": float(balanced_accuracy_score(labels, predictions)),
        "f1_macro": float(f1_score(labels, predictions, average="macro", zero_division=0)),
    }


def class_recall(labels, predictions):
    return {
        int(label): float((predictions[labels == label] == label).mean())
        for label in sorted(labels.unique())
    }


def log_local_model(model, X, directory):
    path = directory / "model"
    suffix = X.head(5)
    with mlflow.start_run() as run:
        mlflow.sklearn.save_model(
            model, str(path), serialization_format="cloudpickle",
            signature=infer_signature(suffix, model.predict(suffix)),
        )
        mlflow.log_artifacts(str(path), artifact_path="model")
        run_id = run.info.run_id
    return run_id


def exercise_promotion(scope, client, name, log_model, candidate, baseline, X, predictions, replay_key=None,
                       training_manifest="validation"):
    scope["client"], scope["full_model_name"] = client, name
    weak_run = log_model(baseline)
    weak = mlflow.register_model(f"runs:/{weak_run}/model", name)
    client.set_registered_model_alias(name, "Champion", weak.version)

    candidate_run = log_model(candidate)
    context = {"careflow_release_key": replay_key, "careflow_training_manifest": training_manifest,
               "careflow_evaluated_champion": f"{weak.version}:{weak_run}"} if replay_key else None
    verified_predictions, probabilities = verified_probability_evidence(candidate, X)
    if not np.array_equal(verified_predictions, predictions):
        raise ValueError("Synthetic promotion evidence differs from the evaluated predictions")
    checked = scope["register_verified_candidate"](candidate_run, X, predictions, context, probabilities, candidate.classes_)
    assert checked.run_id == candidate_run
    if context:
        def versions():
            return sorted((str(item.version), item.run_id) for item in
                          client.search_model_versions(f"name = '{name}'", max_results=25))
        before_retry = versions()
        reused = scope["register_verified_candidate"](
            candidate_run, X, predictions, context, probabilities, candidate.classes_)
        assert reused.version == checked.version and reused.run_id == candidate_run
        assert versions() == before_retry, "Release replay registered another model version"
        for retry_run, retry_context, reason in (
            (candidate_run, {**context, "careflow_training_manifest": training_manifest + "-changed"},
             "different training manifest"),
            (weak_run, context, "different originating training run"),
        ):
            try:
                scope["register_verified_candidate"](retry_run, X, predictions, retry_context,
                                                      probabilities, candidate.classes_)
            except RuntimeError as error:
                if reason not in str(error):
                    raise
            else:
                raise AssertionError("Conflicting release replay was not rejected")
            assert versions() == before_retry, "Rejected replay changed the version inventory"
            alias = client.get_model_version_by_alias(name, "Champion")
            assert alias.version == checked.version and alias.run_id == candidate_run
    assert client.get_model_version_by_alias(name, "Champion").version == checked.version

    try:
        scope["register_verified_candidate"](weak_run, X, predictions)
    except RuntimeError as error:
        if "predictions differ" not in str(error):
            raise
    else:
        raise AssertionError("Artifact mismatch did not block promotion")
    assert client.get_model_version_by_alias(name, "Champion").version == checked.version
    return {
        "starting_alias": weak.version,
        "verified_alias": checked.version,
        "manifest_reused_verified_version": bool(context),
        "release_key": context["careflow_release_key"] if context else None,
        "training_manifest": training_manifest if context else None,
        "release_retry_added_versions": 0 if context else None,
        "conflicting_manifest_and_run_rejected": bool(context),
        "mismatched_artifact_preserved_alias": True,
    }


def local_promotion(scope, candidate, baseline, X, predictions, work, training_context):
    with TemporaryDirectory(prefix="careflow-local-registry-") as directory:
        local = Path(directory)
        uri = (local / "registry").as_uri()
        os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"
        mlflow.set_tracking_uri(uri)
        mlflow.set_registry_uri(uri)
        mlflow.set_experiment("synthetic-promotion-benchmark")
        client = mlflow.MlflowClient(tracking_uri=uri, registry_uri=uri)
        paths = iter((local, work))
        return exercise_promotion(
            scope, client, "isolated-triage", lambda model: log_local_model(model, X, next(paths)),
            candidate, baseline, X, predictions,
            replay_key=training_context["careflow_release_key"],
            training_manifest=training_context["careflow_training_manifest"],
        )


def workspace_promotion(scope, candidate, baseline, X, predictions, validation_id, experiment_path):
    if not re.fullmatch(r"[a-f0-9]{12}", validation_id):
        raise ValueError("Workspace validation requires a unique 12-character hex ID")
    prefix = "workspace.careflow360_gold.triage_release_validation_"
    name = prefix + validation_id
    if (not isinstance(experiment_path, str)
            or not experiment_path.startswith(("/Workspace/Users/", "/Users/"))
            or not experiment_path.endswith(f"/triage_release_validation_{validation_id}")):
        raise ValueError("Use a private, uniquely named validation experiment")
    mlflow.set_tracking_uri("databricks")
    mlflow.set_registry_uri("databricks-uc")
    client = mlflow.MlflowClient(tracking_uri="databricks", registry_uri="databricks-uc")
    try:
        client.get_registered_model(name)
    except MlflowException as error:
        if error.error_code not in {"RESOURCE_DOES_NOT_EXIST", "RESOURCE_NOT_FOUND"}:
            raise
    else:
        raise ValueError("Workspace validation model name already exists")
    if client.get_experiment_by_name(experiment_path) is not None:
        raise ValueError("Workspace validation experiment already exists")
    mlflow.set_experiment(experiment_path)

    def log_model(model):
        with mlflow.start_run(run_name="synthetic-release-validation") as run:
            mlflow.sklearn.log_model(model, artifact_path="model", input_example=X.head(5),
                                     serialization_format="cloudpickle")
            return run.info.run_id

    return {"registry_model": name, **exercise_promotion(
        scope, client, name, log_model, candidate, baseline, X, predictions,
        replay_key=f"isolated-{validation_id}",
    )}


def match_vital_revisions(evaluation, vitals, intake_predictions):
    keys = ["patient_id", "encounter_id"]
    if evaluation[keys].isna().any().any() or evaluation.duplicated(keys).any():
        raise ValueError("Synthetic evaluation encounters must have unique complete keys")
    if len(intake_predictions) != len(evaluation):
        raise ValueError("Intake prediction length differs from the evaluation cohort")
    if vitals[keys + ["event_ts", "event_id"]].isna().any().any() or vitals.duplicated("event_id").any():
        raise ValueError("Synthetic vital revisions must have complete unique event identities")
    keyed = evaluation.assign(_intake_prediction=intake_predictions)
    latest = vitals.sort_values(["event_ts", "event_id"]).drop_duplicates(keys, keep="last")
    return keyed.merge(latest, on=keys, how="inner", validate="one_to_one", suffixes=("", "_updated"))


def evaluate(pinned_version, model_source=None, validation_id=None, experiment_path=None):
    scope = production_contract(model_source)
    features = scope["features"]
    training = cohort("independent-eval-training-v1", 1400)
    evaluation, vitals = cohort("independent-eval-unseen-v1", 600, with_vitals=True)
    assert not set(training.patient_id) & set(evaluation.patient_id)
    X_train, y_train = training[features], training["triage_acuity"]
    X, labels = evaluation[features], evaluation["triage_acuity"]
    start = perf_counter()
    candidate = scope["pipeline"].fit(X_train, y_train)
    fit_seconds = round(perf_counter() - start, 3)
    predictions, _ = verified_probability_evidence(candidate, X)
    baseline = DummyClassifier(strategy="most_frequent").fit(X_train, y_train)
    candidate_metrics = metrics(labels, predictions)
    baseline_metrics = metrics(labels, baseline.predict(X))
    gate = {**candidate_metrics, **{f"dummy_{name}": value for name, value in baseline_metrics.items()}}
    assert scope["beats_majority_baseline"](gate)
    assert scope["candidate_wins_same_holdout"](candidate_metrics, baseline_metrics)
    assert not scope["candidate_wins_same_holdout"](candidate_metrics, candidate_metrics)
    report = {
        "training_patients": len(training), "unseen_patients": len(evaluation),
        "patient_overlap": 0, "fit_seconds_local": fit_seconds,
        "candidate": candidate_metrics, "majority_baseline": baseline_metrics,
        "candidate_recall_by_class": class_recall(labels, predictions),
        "class_support": {int(label): int(rows) for label, rows in labels.value_counts().items()},
    }

    alternative = Pipeline([("preprocessor",clone(candidate.named_steps["preprocessor"])),
                            ("model",ExtraTreesClassifier(n_estimators=96,max_depth=12,
                                      min_samples_leaf=2,random_state=42,n_jobs=2))])
    alternative.fit(X_train,y_train)
    report["extra_trees_same_independent_cohort"]=metrics(labels,alternative.predict(X))
    if pinned_version:
        model = "workspace.careflow360_gold.triage_acuity_model"
        remote = mlflow.MlflowClient(tracking_uri="databricks", registry_uri="databricks-uc")
        before = remote.get_model_version_by_alias(model, "Champion")
        assert before.version == pinned_version, "Champion moved before evaluation"
        mlflow.set_tracking_uri("databricks")
        mlflow.set_registry_uri("databricks-uc")
        champion = mlflow.sklearn.load_model(f"models:/{model}/{pinned_version}")
        champion_predictions, probs = verified_probability_evidence(champion, X)
        confidence = probs.max(axis=1)
        label_array = np.asarray(labels)
        report["class4_prediction_counts"] = {int(k):int(v) for k,v in
            pd.Series(champion_predictions[label_array==4]).value_counts().items()}
        revised = match_vital_revisions(evaluation, vitals, champion_predictions)
        if revised.empty:
            raise RuntimeError("No matched synthetic vital revisions")
        for feature in ("heart_rate","spo2","systolic_bp","diastolic_bp","respiratory_rate","temperature_c"):
            revised[feature]=revised[feature+"_updated"]
        revised["shock_index"]=revised["heart_rate"]/revised["systolic_bp"]
        revised_predictions=champion.predict(revised[features])
        report["revised_vital_sensitivity"]={"encounters":len(revised),
            "unmatched_intake_encounters":len(evaluation)-len(revised),
            "class_changed_fraction":float(np.mean(revised["_intake_prediction"].to_numpy()!=revised_predictions)),
            "change_two_or_more_fraction":float(np.mean(abs(revised["_intake_prediction"].to_numpy()-revised_predictions)>=2)),
            "independent_post_vital_outcome_labels":0}
        second=cohort("independent-eval-second-seed",600)
        report["second_seed_holdout"]=metrics(second.triage_acuity,champion.predict(second[features]))
        report["independent_uncertainty"]={
            "multiclass_brier":float(np.mean(np.sum((probs-(label_array[:,None]==champion.classes_[None,:]))**2,axis=1))),
            "mean_confidence":float(confidence.mean()),
            "ordinal_mae":float(np.mean(abs(champion_predictions-label_array))),
            "two_or_more_class_errors":int(np.sum(abs(champion_predictions-label_array)>=2)),
            "bins":[{"lower":lo/10,"count":int(mask.sum()),
                     "confidence":float(confidence[mask].mean()),"accuracy":float(np.mean(champion_predictions[mask]==label_array[mask]))}
                    for lo in range(10) if (mask:=((confidence>=lo/10)&(confidence<(lo+1)/10 if lo<9 else confidence<=1))).any()]}

        report["pinned_champion"] = {
            "version": before.version, "run_id": before.run_id,
            **metrics(labels, champion_predictions),
            "recall_by_class": class_recall(labels, champion_predictions),
        }

    if validation_id:
        report["isolated_promotion"] = workspace_promotion(
            scope, candidate, baseline, X, predictions, validation_id, experiment_path,
        )
    else:
        with TemporaryDirectory(prefix="careflow-local-model-") as directory:
            report["isolated_promotion"] = local_promotion(
                scope, candidate, baseline, X, predictions, Path(directory),
                scope["training_release_manifest"](training, candidate, "force", datetime.now(timezone.utc)),
            )
    if pinned_version:
        assert remote.get_model_version_by_alias(model, "Champion").version == pinned_version

    reference = training["heart_rate"]
    observed = evaluation["heart_rate"]
    report["synthetic_heart_rate_reference"] = {
        "reference_n": len(reference), "evaluation_n": len(observed),
        "observed_shift_sd": float((observed.mean() - reference.mean()) / reference.std()),
        "injected_plus_15_bpm_shift_sd": float(((observed + 15).mean() - reference.mean()) / reference.std()),
    }
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--read-champion-version", help="Read one approved UC version for cohort evaluation")
    print(json.dumps(evaluate(parser.parse_args().read_champion_version), indent=2, sort_keys=True))
