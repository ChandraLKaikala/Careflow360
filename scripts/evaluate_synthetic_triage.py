"""Evaluate fresh synthetic patients and test promotion in a temporary MLflow registry."""
import argparse
import ast
import json
import math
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
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.metrics import accuracy_score, balanced_accuracy_score, f1_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
from test_end_to_end_contracts import FakeDbutils, FakeFs, FakeSpark, GENERATOR, event_rows, execute_code


def cohort(name, size):
    storage = FakeFs()
    settings = {"run_id": name, "num_patients": str(size), "num_batches": "5"}
    execute_code(GENERATOR, FakeSpark(), FakeDbutils(settings, storage))
    rows = pd.DataFrame(event_rows(storage, "triage"))
    rows["shock_index"] = rows["heart_rate"] / rows["systolic_bp"]
    return rows


def production_contract(model_source=None):
    path = ROOT / "src/notebooks/04_train_triage_model.py"
    tree = ast.parse(model_source if model_source is not None else path.read_text())
    train = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                 and node.name == "train_candidate")
    top = {"numeric", "categorical", "features"}
    model = {"numeric_pipe", "categorical_pipe", "preprocessor", "model", "pipeline"}
    helpers = {"beats_majority_baseline", "candidate_wins_same_holdout",
               "find_registered_release", "register_verified_candidate"}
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
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(path), "exec"), scope)
    return scope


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


def exercise_promotion(scope, client, name, log_model, candidate, baseline, X, predictions, replay_key=None):
    scope["client"], scope["full_model_name"] = client, name
    weak_run = log_model(baseline)
    weak = mlflow.register_model(f"runs:/{weak_run}/model", name)
    client.set_registered_model_alias(name, "Champion", weak.version)

    candidate_run = log_model(candidate)
    context = {"careflow_release_key": replay_key, "careflow_training_manifest": "validation"} if replay_key else None
    checked = scope["register_verified_candidate"](candidate_run, X, predictions, context)
    assert checked.run_id == candidate_run
    if context:
        reused = scope["register_verified_candidate"]("retry-without-new-model", X, predictions, context)
        assert reused.version == checked.version and reused.run_id == candidate_run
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
        "mismatched_artifact_preserved_alias": True,
    }


def local_promotion(scope, candidate, baseline, X, predictions, work):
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


def evaluate(pinned_version, model_source=None, validation_id=None, experiment_path=None):
    scope = production_contract(model_source)
    features = scope["features"]
    training = cohort("independent-eval-training-v1", 1400)
    evaluation = cohort("independent-eval-unseen-v1", 600)
    assert not set(training.patient_id) & set(evaluation.patient_id)
    X_train, y_train = training[features], training["triage_acuity"]
    X, labels = evaluation[features], evaluation["triage_acuity"]
    start = perf_counter()
    candidate = scope["pipeline"].fit(X_train, y_train)
    fit_seconds = round(perf_counter() - start, 3)
    predictions = candidate.predict(X)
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

    if pinned_version:
        model = "workspace.careflow360_gold.triage_acuity_model"
        remote = mlflow.MlflowClient(tracking_uri="databricks", registry_uri="databricks-uc")
        before = remote.get_model_version_by_alias(model, "Champion")
        assert before.version == pinned_version, "Champion moved before evaluation"
        mlflow.set_tracking_uri("databricks")
        mlflow.set_registry_uri("databricks-uc")
        champion = mlflow.sklearn.load_model(f"models:/{model}/{pinned_version}")
        champion_predictions = champion.predict(X)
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
