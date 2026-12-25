"""Compare synthetic revised-vital labels without treating sensitivity as suitability."""
import argparse
from collections import defaultdict
import csv
from datetime import datetime
import hashlib
import io
import json
from decimal import Decimal, InvalidOperation
from pathlib import Path
import re


EVENT = ("patient_id", "encounter_id", "vital_event_id")
CLASSES = (1, 2, 3, 4, 5)
PROVENANCE_TIMES = ("intake_feature_snapshot_ts", "intake_feature_inputs_ingested_at",
                    "intake_scored_at", "latest_vital_ts", "feature_snapshot_ts",
                    "revision_feature_inputs_ingested_at", "revision_scored_at")


def key(row):
    identifiers = tuple(row.get(field) for field in EVENT)
    if any(not isinstance(value, str) or not value or value != value.strip() for value in identifiers):
        raise ValueError("Missing or noncanonical synthetic event identity")
    return identifiers


def acuity(value):
    if value not in ("1", "2", "3", "4", "5"):
        raise ValueError("Expected a synthetic acuity class from 1 through 5")
    return int(value)


def timestamp(value):
    # fromisoformat normalizes offset minutes such as +00:60 and truncates
    # sub-microsecond differences. Neither is safe for a holdout boundary.
    if not isinstance(value, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}"
            r"(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-5][0-9])", value):
        raise ValueError("Event and review timestamps require a time zone and microsecond precision or coarser")
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def classification_metrics(references, predictions):
    """Fixed five-class macro-F1; balanced accuracy averages supported class recalls."""
    if (len(references) != len(predictions)
            or any(type(label) is not int or label not in CLASSES for label in (*references, *predictions))):
        raise ValueError("Metrics require aligned labels from the five-class contract")
    by_class = []
    for label in CLASSES:
        support = sum(value == label for value in references)
        predicted = sum(value == label for value in predictions)
        correct = sum(actual == guess == label for actual, guess in zip(references, predictions))
        by_class.append({"class": label, "support": support, "predicted": predicted,
                         "correct": correct, "recall": correct/support if support else None,
                         "f1": 2*correct/(support+predicted) if support+predicted else None})
    recalls = [row["recall"] for row in by_class if row["support"]]
    return {"accuracy": sum(a == b for a, b in zip(references, predictions))/len(references)
                        if references else None,
            "macro_f1_five_classes": sum(row["f1"] or 0 for row in by_class)/len(CLASSES)
                                    if references else None,
            "balanced_accuracy_supported_classes": sum(recalls)/len(recalls) if recalls else None,
            "classes_with_reference_support": len(recalls), "by_class": by_class}


def probability(value):
    if value is None or value == "":
        return None
    if type(value) not in (int, float, str) or "_" in str(value):
        raise ValueError("Invalid raw confidence")
    try:
        value = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("Invalid raw confidence") from exc
    if not value.is_finite() or not Decimal("0.199999999999") <= value <= 1:
        raise ValueError("Raw maximum confidence is outside the five-class probability bounds")
    return float(value)


def canonical_token(value):
    return isinstance(value, str) and bool(value) and value == value.strip()


def model_lineage(version, run):
    if (not isinstance(version, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", version)
            or not canonical_token(run)):
        raise ValueError("Missing or mismatched model lineage")
    return version, run


def pair_provenance(row):
    """Legacy missing metadata remains unknown; contradictory supplied metadata fails."""
    times = {field: timestamp(row[field]) for field in PROVENANCE_TIMES if row.get(field)}
    intake_id = row.get("intake_event_id")
    revision_id = row.get("revision_intake_event_id")
    if any(value not in (None, "") and not canonical_token(value) for value in (intake_id, revision_id)):
        raise ValueError("Noncanonical intake feature event identity")
    if intake_id and revision_id and intake_id != revision_id:
        raise ValueError("Prediction pair uses different intake feature events")
    for feature, scoring in (("intake_feature_snapshot_ts", "intake_scored_at"),
                             ("intake_feature_inputs_ingested_at", "intake_scored_at"),
                             ("feature_snapshot_ts", "revision_scored_at"),
                             ("revision_feature_inputs_ingested_at", "revision_scored_at")):
        if feature in times and scoring in times and times[feature] > times[scoring]:
            raise ValueError("Feature measurement or ingestion occurs after its prediction")
    if all(field in times for field in ("intake_scored_at", "revision_scored_at")):
        if times["intake_scored_at"] > times["revision_scored_at"]:
            raise ValueError("Original intake prediction was scored after the vital revision")
    if ("intake_feature_inputs_ingested_at" in times and "revision_scored_at" in times
            and times["intake_feature_inputs_ingested_at"] > times["revision_scored_at"]):
        raise ValueError("Intake ingestion occurs after its prediction revision")
    if "feature_snapshot_ts" in times and any(
            times[field] > times["feature_snapshot_ts"]
            for field in ("latest_vital_ts", "intake_feature_snapshot_ts") if field in times):
        raise ValueError("Revision feature timestamp does not match its contributing events")
    if all(field in times for field in ("intake_feature_snapshot_ts", "latest_vital_ts", "feature_snapshot_ts")):
        if times["feature_snapshot_ts"] != max(times["intake_feature_snapshot_ts"], times["latest_vital_ts"]):
            raise ValueError("Revision feature timestamp does not match its contributing events")
    if all(field in times for field in ("intake_feature_inputs_ingested_at", "revision_feature_inputs_ingested_at")):
        if times["revision_feature_inputs_ingested_at"] < times["intake_feature_inputs_ingested_at"]:
            raise ValueError("Revision input availability precedes its intake input")
    return times, len(times) == len(PROVENANCE_TIMES) and bool(intake_id and revision_id)


def training_populations(rows):
    """Check supplied training IDs against the existing MLflow cohort digest contract."""
    populations = {}
    for row in rows:
        lineage = model_lineage(row["model_version"], row["model_run_id"])
        patient = row["patient_id"]
        policy = row.get("careflow_patient_partition", "")
        if policy not in ("", "careflow-patient-v1"):
            raise ValueError("Unsupported training cohort partition")
        encoding = "sorted-json-v1" if policy else "sorted-pipe-legacy"
        digest = row["train_cohort_sha256"].strip()
        cutoff = timestamp(row["training_cutoff"])
        if (not all(lineage) or not patient or patient != patient.strip() or (not policy and "|" in patient)
                or re.fullmatch(r"[0-9a-f]{64}", digest) is None):
            raise ValueError("Invalid training population identity or cohort digest")
        current = populations.setdefault(lineage, {"patients": set(), "cutoff": cutoff, "digest": digest,
                                                   "encoding": encoding})
        if (current["cutoff"] != cutoff or current["digest"] != digest
                or current["encoding"] != encoding or patient in current["patients"]):
            raise ValueError("Conflicting or duplicate training population evidence")
        current["patients"].add(patient)
    if not populations:
        raise ValueError("Training population export must be nonempty")
    for current in populations.values():
        ordered = sorted(current["patients"])
        encoded = (json.dumps(ordered, separators=(",", ":")) if current["encoding"] == "sorted-json-v1"
                   else "|".join(ordered))
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        if digest != current["digest"]:
            raise ValueError("Training population does not match the recorded cohort digest")
    return populations


def evaluate(pairs, labels, training_rows=None):
    training = training_populations(training_rows) if training_rows is not None else None
    population = {}
    intakes = defaultdict(dict)
    version_runs = {}
    groups = defaultdict(list)
    all_groups = defaultdict(list)
    for row in pairs:
        identity = key(row)
        if identity in population:
            raise ValueError("Duplicate prediction pair")
        version, run = model_lineage(row["revision_model_version"], row["revision_model_run_id"])
        intake_lineage = model_lineage(row["intake_model_version"], row["intake_model_run_id"])
        if intake_lineage != (version, run):
            raise ValueError("Missing or mismatched model lineage")
        if version_runs.setdefault(version, run) != run:
            raise ValueError("One model version identifies conflicting source runs")
        times, complete = pair_provenance(row)
        if training is not None:
            context = training.get((version, run))
            if context is None or not complete:
                raise ValueError("Held-out evaluation requires exact training lineage and complete feature provenance")
            if context["encoding"] == "sorted-pipe-legacy" and "|" in identity[0]:
                raise ValueError("Ambiguous evaluation patient under the legacy training digest")
            if identity[0] in context["patients"]:
                raise ValueError("Evaluation patient overlaps the model training population")
            if min(times[field] for field in ("intake_feature_snapshot_ts", "intake_feature_inputs_ingested_at",
                                              "latest_vital_ts")) <= context["cutoff"]:
                raise ValueError("Temporal holdout contains an event or intake ingestion at or before training cutoff")
        population[identity] = {"version": version, "run": run,
                                "event_time": timestamp(row["feature_snapshot_ts"]),
                                "intake": acuity(row["intake_class"]), "revision": acuity(row["revision_class"]),
                                "intake_confidence": probability(row.get("intake_raw_max_probability")),
                                "revision_confidence": probability(row.get("revision_raw_max_probability")),
                                "complete_provenance": complete}
        # Intake predictions are insert-only per encounter. Retain known fields
        # across sparse exports, without filling in missing provenance.
        intake = intakes[identity[:2]]
        evidence = {"lineage": intake_lineage, "class": population[identity]["intake"],
                    "confidence": population[identity]["intake_confidence"],
                    "event": row.get("intake_event_id") or row.get("revision_intake_event_id"),
                    **{k: v for k, v in times.items() if k.startswith("intake_")}}
        for field, value in evidence.items():
            if value not in ("", None) and intake.setdefault(field, value) != value:
                raise ValueError("Conflicting original intake evidence within one encounter")
        all_groups[version, run].append(population[identity])
        groups[version, run]
    seen = set()
    for row in labels:
        identity = key(row)
        if identity in seen or identity not in population:
            raise ValueError("Duplicate or unmatched adjudication")
        seen.add(identity)
        pair = population[identity]
        if (row["label_origin"] != "independent_synthetic_review"
                or not canonical_token(row["review_id"])
                or timestamp(row["reviewed_at"]) < pair["event_time"]):
            raise ValueError("Expected a documented independent review after the event")
        reference = acuity(row["reference_acuity"])
        groups[pair["version"], pair["run"]].append((identity, reference, pair))
    results = []
    for (version, run), matched in sorted(groups.items()):
        n = len(matched)
        intake_errors = [abs(pair["intake"]-reference) for _, reference, pair in matched]
        revision_errors = [abs(pair["revision"]-reference) for _, reference, pair in matched]
        model_pairs = all_groups[version, run]
        confidences = [pair for pair in model_pairs if pair["intake_confidence"] is not None
                       and pair["revision_confidence"] is not None]
        reference = [ref for _, ref, _ in matched]
        results.append({"model_version": version, "model_run_id": run,
                        "prediction_pairs": len(model_pairs), "reviewed_events": n,
                        "reviewed_patients": len({x[0][0] for x in matched}),
                        "reviewed_encounters": len({x[0][:2] for x in matched}),
                        "intake_ordinal_mae": sum(intake_errors)/n if n else None,
                        "revision_ordinal_mae": sum(revision_errors)/n if n else None,
                        "revision_closer": sum(r < i for i, r in zip(intake_errors, revision_errors)),
                        "revision_further": sum(r > i for i, r in zip(intake_errors, revision_errors)),
                        "intake_classification": classification_metrics(reference, [p["intake"] for _, _, p in matched]),
                        "revision_classification": classification_metrics(reference, [p["revision"] for _, _, p in matched]),
                        "confidence_pairs": len(confidences),
                        "mean_intake_raw_confidence": sum(p["intake_confidence"] for p in confidences)/len(confidences)
                                                      if confidences else None,
                        "mean_revision_raw_confidence": sum(p["revision_confidence"] for p in confidences)/len(confidences)
                                                        if confidences else None,
                        "mean_raw_confidence_change": sum(p["revision_confidence"]-p["intake_confidence"]
                                                          for p in confidences)/len(confidences) if confidences else None,
                        "pairs_with_complete_feature_provenance": sum(p["complete_provenance"] for p in model_pairs),
                        "patient_and_temporal_holdout": "CHECKED_AGAINST_SUPPLIED_TRAINING_EVIDENCE"
                                                        if training is not None else "NOT_VERIFIED",
                        "training_cohort_sha256": training[version, run]["digest"] if training is not None else None,
                        "training_cohort_encoding": training[version, run]["encoding"] if training is not None else None,
                        "training_cutoff": training[version, run]["cutoff"].isoformat() if training is not None else None})
    return {"prediction_pairs": len(population), "reviewed_events": len(seen),
            "unreviewed_events": len(population)-len(seen), "by_model": results,
            "scope": "Synthetic paired metrics only; no suitability, promotion or clinical acceptance decision",
            "metric_contract": {"macro_f1": "Fixed classes 1-5; absent-class F1 contributes zero when any reviewed event exists",
                                "balanced_accuracy": "Mean recall over classes with reference support; inspect class counts",
                                "confidence": "Uncalibrated paired changes across all prediction pairs, independently of labels",
                                "independence": "Review independence and authoritative training export require external verification",
                                "correlation": "Multiple events within a patient or encounter are not independent samples"}}


def csv_rows(stream, required):
    reader = csv.DictReader(stream, strict=True)
    names = reader.fieldnames or []
    if (not all(name and name == name.strip() for name in names)
            or len(names) != len(set(names)) or not set(required).issubset(names)):
        raise ValueError("Missing, malformed or duplicate CSV column names")
    return validated_csv_rows(reader)


def validated_csv_rows(reader):
    for row in reader:
        if None in row or any(value is None for value in row.values()):
            raise ValueError(f"Invalid CSV field count at line {reader.line_num}")
        yield row


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("synthetic_pairs")
    parser.add_argument("independent_reviews")
    parser.add_argument("--training-population", help="Optional complete patient CSV with exact MLflow lineage, cutoff and cohort digest")
    args = parser.parse_args()
    paths = {"prediction_pairs": args.synthetic_pairs, "independent_reviews": args.independent_reviews,
             "evaluator_source": __file__}
    if args.training_population:
        paths["training_population"] = args.training_population
    # Evaluate and hash the same byte snapshots; do not reread mutable input paths after evaluation.
    content = {name: Path(path).read_bytes() for name, path in paths.items()}
    scores = csv_rows(io.StringIO(content["prediction_pairs"].decode("utf-8")),
                      (*EVENT, "feature_snapshot_ts", "intake_class", "revision_class",
                       "intake_model_version", "intake_model_run_id", "revision_model_version", "revision_model_run_id"))
    reviews = csv_rows(io.StringIO(content["independent_reviews"].decode("utf-8")),
                       (*EVENT, "label_origin", "review_id", "reviewed_at", "reference_acuity"))
    training = csv_rows(io.StringIO(content["training_population"].decode("utf-8")),
                        ("patient_id", "model_version", "model_run_id", "training_cutoff", "train_cohort_sha256")) \
               if args.training_population else None
    result = evaluate(scores, reviews, training)
    result["input_sha256"] = {name: hashlib.sha256(data).hexdigest() for name, data in content.items()}
    print(json.dumps(result, indent=2, allow_nan=False))
