"""Evaluate synthetic event labels against two predictions from the same model lineage."""
import argparse
from collections import defaultdict
import csv
from datetime import datetime
import json


EVENT = ("patient_id", "encounter_id", "vital_event_id")


def key(row):
    identifiers = tuple(row.get(field, "").strip() for field in EVENT)
    if not all(identifiers):
        raise ValueError("Missing synthetic event identity")
    return identifiers


def acuity(value):
    if value not in ("1", "2", "3", "4", "5"):
        raise ValueError("Expected a synthetic acuity class from 1 through 5")
    return int(value)


def timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("Event and review timestamps require a time zone")
    return parsed


def evaluate(pairs, labels):
    population = {}
    for row in pairs:
        identity = key(row)
        if identity in population:
            raise ValueError("Duplicate prediction pair")
        version, run = row["revision_model_version"].strip(), row["revision_model_run_id"].strip()
        intake_lineage = row["intake_model_version"].strip(), row["intake_model_run_id"].strip()
        if not version or not run or intake_lineage != (version, run):
            raise ValueError("Missing or mismatched model lineage")
        population[identity] = (version, run, timestamp(row["feature_snapshot_ts"]),
                                acuity(row["intake_class"]), acuity(row["revision_class"]))
    groups = defaultdict(list)
    for version, run, *_ in population.values():
        groups[version, run]
    seen = set()
    for row in labels:
        identity = key(row)
        if identity in seen or identity not in population:
            raise ValueError("Duplicate or unmatched adjudication")
        seen.add(identity)
        version, run, event_time, intake, revised = population[identity]
        if (row["label_origin"] != "independent_synthetic_review"
                or not row["review_id"].strip()
                or timestamp(row["reviewed_at"]) < event_time):
            raise ValueError("Expected a documented independent review after the event")
        reference = acuity(row["reference_acuity"])
        groups[version, run].append((identity[:2], abs(intake-reference), abs(revised-reference)))
    results = []
    for (version, run), matched in sorted(groups.items()):
        n = len(matched)
        intake_error = sum(item[1] for item in matched)
        revision_error = sum(item[2] for item in matched)
        results.append({"model_version": version, "model_run_id": run,
                        "reviewed_events": n, "reviewed_encounters": len({x[0] for x in matched}),
                        "intake_ordinal_mae": intake_error/n if n else None,
                        "revision_ordinal_mae": revision_error/n if n else None,
                        "revision_closer": sum(x[2] < x[1] for x in matched),
                        "revision_further": sum(x[2] > x[1] for x in matched)})
    return {"prediction_pairs": len(population), "reviewed_events": len(seen),
            "unreviewed_events": len(population)-len(seen), "by_model": results}


def csv_rows(stream, required):
    reader = csv.DictReader(stream)
    names = reader.fieldnames or []
    if len(names) != len(set(names)) or not set(required).issubset(names):
        raise ValueError("Missing or duplicate CSV column names")
    return reader


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("synthetic_pairs")
    parser.add_argument("independent_reviews")
    args = parser.parse_args()
    with open(args.synthetic_pairs, newline="") as pairs, open(args.independent_reviews, newline="") as labels:
        scores = csv_rows(pairs, (*EVENT, "feature_snapshot_ts", "intake_class", "revision_class",
                                 "intake_model_version", "intake_model_run_id",
                                 "revision_model_version", "revision_model_run_id"))
        reviews = csv_rows(labels, (*EVENT, "label_origin", "review_id", "reviewed_at", "reference_acuity"))
        print(json.dumps(evaluate(scores, reviews), indent=2, allow_nan=False))
