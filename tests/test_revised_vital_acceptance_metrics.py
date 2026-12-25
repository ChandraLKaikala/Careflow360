"""Generated paired-evaluation contracts; these fixtures are not observed model evidence."""
import csv
import hashlib
import io
import json
from pathlib import Path
import runpy
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/evaluate_revised_vital_labels.py"
EVALUATOR = runpy.run_path(str(SCRIPT))
EVALUATE = EVALUATOR["evaluate"]


def pair(patient="evaluation-only", event="vital-1"):
    return {"patient_id": patient, "encounter_id": "encounter-1", "vital_event_id": event,
            "intake_model_version": "19", "intake_model_run_id": "synthetic-model-run",
            "revision_model_version": "19", "revision_model_run_id": "synthetic-model-run",
            "intake_class": "4", "revision_class": "2",
            "intake_feature_snapshot_ts": "2026-11-01T11:00:00Z",
            "intake_feature_inputs_ingested_at": "2026-11-01T11:01:00Z",
            "intake_scored_at": "2026-11-01T11:02:00Z",
            "feature_snapshot_ts": "2026-11-01T12:00:00Z", "latest_vital_ts": "2026-11-01T12:00:00Z",
            "revision_feature_inputs_ingested_at": "2026-11-01T12:01:00Z",
            "revision_scored_at": "2026-11-01T12:02:00Z",
            "intake_event_id": "intake-1", "revision_intake_event_id": "intake-1",
            "intake_raw_max_probability": "0.8", "revision_raw_max_probability": "0.7"}


def label(score, reference="2"):
    return {**{field: score[field] for field in ("patient_id", "encounter_id", "vital_event_id")},
            "reviewed_at": "2026-11-01T12:01:00Z", "label_origin": "independent_synthetic_review",
            "review_id": "unit-fixture-only", "reference_acuity": reference}


def training(patient="training-only"):
    return [{"patient_id": patient, "model_version": "19", "model_run_id": "synthetic-model-run",
             "training_cutoff": "2026-11-01T10:00:00Z",
             "train_cohort_sha256": hashlib.sha256(patient.encode()).hexdigest()}]


class RevisedVitalAcceptanceMetrics(unittest.TestCase):
    def test_five_class_metrics_use_the_same_reviewed_events(self):
        pairs = [{**pair(str(index)), "intake_class": str(guess), "revision_class": str(index)}
                 for index, guess in enumerate((1, 2, 3, 3, 4), 1)]
        labels = [label(row, str(index)) for index, row in enumerate(pairs, 1)]
        result = EVALUATE(pairs, labels)["by_model"][0]
        self.assertEqual(result["reviewed_patients"], 5)
        intake = result["intake_classification"]
        revised = result["revision_classification"]
        self.assertAlmostEqual(intake["macro_f1_five_classes"], 8/15)
        self.assertAlmostEqual(intake["balanced_accuracy_supported_classes"], 0.6)
        self.assertEqual([x["recall"] for x in intake["by_class"]], [1, 1, 1, 0, 0])
        self.assertEqual(revised["macro_f1_five_classes"], 1)
        self.assertEqual(revised["balanced_accuracy_supported_classes"], 1)
        self.assertEqual(revised["classes_with_reference_support"], 5)
        self.assertEqual(result["revision_closer"], 2)
        self.assertAlmostEqual(result["mean_raw_confidence_change"], -0.1)

    def test_missing_labels_preserve_null_performance(self):
        result = EVALUATE([pair()], [])
        self.assertEqual(result["reviewed_events"], 0)
        self.assertEqual(result["unreviewed_events"], 1)
        model = result["by_model"][0]
        for key in ("intake_classification", "revision_classification"):
            self.assertIsNone(model[key]["accuracy"])
            self.assertIsNone(model[key]["macro_f1_five_classes"])
            self.assertIsNone(model[key]["balanced_accuracy_supported_classes"])
            self.assertTrue(all(x["recall"] is None for x in model[key]["by_class"]))
        self.assertEqual(model["confidence_pairs"], 1)
        self.assertEqual(model["patient_and_temporal_holdout"], "NOT_VERIFIED")

    def test_absent_classes_have_explicit_support(self):
        value = pair()
        model = EVALUATE([value], [label(value)])["by_model"][0]
        metrics = model["revision_classification"]
        self.assertEqual(metrics["classes_with_reference_support"], 1)
        self.assertEqual(metrics["macro_f1_five_classes"], 0.2)
        self.assertEqual(metrics["balanced_accuracy_supported_classes"], 1)
        self.assertEqual([x["support"] for x in metrics["by_class"]], [0, 1, 0, 0, 0])
        self.assertIsNone(metrics["by_class"][0]["recall"])

    def test_repeated_patient_events_are_not_reported_as_independent_patients(self):
        pairs = [pair(), pair(event="vital-2")]
        result = EVALUATE(pairs, [label(row) for row in pairs])["by_model"][0]
        self.assertEqual((result["reviewed_events"], result["reviewed_encounters"], result["reviewed_patients"]), (2, 1, 1))

    def test_missing_paired_confidence_is_unknown(self):
        value = {**pair(), "intake_raw_max_probability": ""}
        result = EVALUATE([value], [label(value)])["by_model"][0]
        self.assertEqual(result["confidence_pairs"], 0)
        self.assertIsNone(result["mean_raw_confidence_change"])

    def test_invalid_confidence_does_not_create_evidence(self):
        for value in ("nan", "inf", "-inf", "-0.1", "1.1"):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "confidence"):
                EVALUATE([{**pair(), "revision_raw_max_probability": value}], [])

    def test_feature_availability_cannot_follow_prediction(self):
        for field in ("intake_feature_snapshot_ts", "intake_feature_inputs_ingested_at",
                      "feature_snapshot_ts", "revision_feature_inputs_ingested_at"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "after its prediction"):
                EVALUATE([{**pair(), field: "2026-11-02T12:00:00Z"}], [])

    def test_feature_identity_and_composite_snapshot_must_agree(self):
        for change, message in (({"revision_intake_event_id": "different"}, "different intake"),
                                ({"latest_vital_ts": "2026-11-01T11:59:00Z"}, "contributing events"),
                                ({"revision_feature_inputs_ingested_at": "2026-11-01T10:59:00Z"}, "precedes")):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, message):
                EVALUATE([{**pair(), **change}], [])

    def test_original_intake_prediction_cannot_be_a_later_recomputation(self):
        with self.assertRaisesRegex(ValueError, "Original intake prediction"):
            EVALUATE([{**pair(), "intake_scored_at": "2026-11-01T12:03:00Z"}], [])
        # Independent synthetic reviews may precede scoring; they need only follow the feature event.
        value = {**pair(), "intake_scored_at": "2026-11-01T12:02:00Z"}
        self.assertEqual(EVALUATE([value], [label(value)])["reviewed_events"], 1)

    def test_supplied_training_cohort_checks_patient_and_time_separation(self):
        value = pair()
        result = EVALUATE([value], [label(value)], training())["by_model"][0]
        self.assertEqual(result["patient_and_temporal_holdout"], "CHECKED_AGAINST_SUPPLIED_TRAINING_EVIDENCE")
        self.assertEqual(result["pairs_with_complete_feature_provenance"], 1)
        self.assertEqual(result["training_cohort_sha256"], training()[0]["train_cohort_sha256"])

    def test_new_training_digest_requires_matching_partition_and_exact_ids(self):
        from test_release_sequence_and_lifecycle import ML_PATH, nodes_from_source
        producer = nodes_from_source(ML_PATH, {"patient_cohort_digest"}, {
            "hashlib": hashlib, "json": json,
        })["patient_cohort_digest"]
        ids = ["z|1", "a", "ü"]
        digest = producer(set(ids))
        self.assertEqual(digest, hashlib.sha256(json.dumps(sorted(ids), separators=(",", ":")).encode()).hexdigest())
        rows = [{**training(patient)[0], "careflow_patient_partition": "careflow-patient-v1",
                 "train_cohort_sha256": digest} for patient in ids]
        report = EVALUATE([pair()], [], rows)["by_model"][0]
        self.assertEqual(report["training_cohort_sha256"], digest)
        self.assertEqual(report["training_cohort_encoding"], "sorted-json-v1")
        with self.assertRaisesRegex(ValueError, "overlaps"):
            EVALUATE([pair("z|1")], [], rows)
        for change in ({"careflow_patient_partition": "other"}, {"careflow_patient_partition": ""},
                       {"train_cohort_sha256": "0" * 64}, {"patient_id": "z"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                EVALUATE([pair()], [], [{**rows[0], **change}, *rows[1:]])
        # A new run must never fall back to a matching legacy hash.
        with self.assertRaises(ValueError):
            EVALUATE([pair()], [], [{**training()[0], "careflow_patient_partition": "careflow-patient-v1"}])

    def test_legacy_training_contract_rejects_pipe_ambiguity_in_both_populations(self):
        rows = [{**training(patient)[0], "train_cohort_sha256": hashlib.sha256(b"a|b").hexdigest()}
                for patient in ("b", "a")]
        self.assertEqual(EVALUATE([pair()], [], rows)["by_model"][0]["training_cohort_encoding"],
                         "sorted-pipe-legacy")
        for scores, population in ((pair(), training("a|b")), (pair("a|b"), rows)):
            with self.assertRaises(ValueError):
                EVALUATE([scores], [], population)

    def test_training_patient_overlap_is_rejected_across_encounters(self):
        value = {**pair(patient="training-only"), "encounter_id": "later-encounter"}
        with self.assertRaisesRegex(ValueError, "overlaps"):
            EVALUATE([value], [], training())

    def test_temporal_holdout_rejects_boundary_and_backdated_events(self):
        for cutoff in ("2026-11-01T11:00:00Z", "2026-11-01T11:30:00Z"):
            with self.subTest(cutoff=cutoff), self.assertRaisesRegex(ValueError, "training cutoff"):
                EVALUATE([pair()], [], [{**training()[0], "training_cutoff": cutoff}])

    def test_holdout_requires_complete_matching_provenance(self):
        for scores, train in (({**pair(), "intake_scored_at": ""}, training()),
                              (pair(), [{**training()[0], "model_run_id": "different"}])):
            with self.subTest(scores=scores, train=train), self.assertRaisesRegex(ValueError, "complete feature provenance"):
                EVALUATE([scores], [], train)

    def test_training_population_digest_duplicates_and_conflicts_fail(self):
        for rows in ([], [{**training()[0], "patient_id": "wrong-patient"}], training()*2,
                     [training()[0], {**training()[0], "patient_id": "extra", "training_cutoff": "2026-11-01T09:00:00Z"}]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                EVALUATE([pair()], [], rows)

    def test_model_lineages_remain_separate(self):
        original = pair()
        different = {**pair(patient="other-patient"), "intake_model_version": "20", "revision_model_version": "20",
                     "intake_model_run_id": "other-run", "revision_model_run_id": "other-run"}
        report = EVALUATE([original, different], [label(original)])["by_model"]
        self.assertEqual([(r["model_version"], r["reviewed_events"]) for r in report], [("19", 1), ("20", 0)])

    def test_csv_evidence_rejects_headers_and_records_that_lose_fields(self):
        read = EVALUATOR["csv_rows"]
        self.assertEqual(list(read(io.StringIO('patient_id,review\np,"valid,quoted"\n'), {"patient_id"})),
                         [{"patient_id": "p", "review": "valid,quoted"}])
        for invalid in ("patient_id,\np,value", "patient_id, review\np,value",
                        "patient_id,review\np", "patient_id,review\np,value,extra"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                list(read(io.StringIO(invalid), {"patient_id"}))
        with self.assertRaises(csv.Error):
            list(read(io.StringIO('patient_id,review\np,"unfinished'), {"patient_id"}))

    def test_padding_cannot_alias_an_independent_review_identity(self):
        with self.assertRaisesRegex(ValueError, "noncanonical"):
            EVALUATE([pair()], [{**label(pair()), "patient_id": " evaluation-only"}])

    def test_partial_provenance_cannot_place_vitals_after_the_feature_snapshot(self):
        bad_pair = {**pair(), "intake_feature_snapshot_ts": "", "latest_vital_ts": "2026-11-01T12:01:00Z"}
        with self.assertRaisesRegex(ValueError, "contributing events"):
            EVALUATE([bad_pair], [])

    def test_cli_binds_exact_csv_inputs_without_exposing_patient_rows(self):
        with TemporaryDirectory() as directory:
            paths = {}
            for name, rows in (("prediction_pairs", [pair()]), ("independent_reviews", [label(pair())]),
                               ("training_population", training())):
                path = Path(directory) / (name + ".csv")
                with path.open("w", newline="") as stream:
                    writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
                    writer.writeheader()
                    writer.writerows(rows)
                paths[name] = path
            completed = subprocess.run([sys.executable, str(SCRIPT), str(paths["prediction_pairs"]),
                                        str(paths["independent_reviews"]), "--training-population",
                                        str(paths["training_population"])], capture_output=True, text=True, check=True)
            result = json.loads(completed.stdout)
            self.assertNotIn("evaluation-only", completed.stdout)
            for name, path in paths.items():
                self.assertEqual(result["input_sha256"][name], hashlib.sha256(path.read_bytes()).hexdigest())
            self.assertEqual(result["input_sha256"]["evaluator_source"], hashlib.sha256(SCRIPT.read_bytes()).hexdigest())

    def test_source_export_feeds_provenance_and_metrics(self):
        query = (ROOT / "sql/export_synthetic_revision_pairs.sql").read_text().replace("workspace.careflow360_gold.", "")
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.create_function("date_format", 2, lambda value, pattern: value)
            shared = ("patient_id TEXT, encounter_id TEXT, feature_snapshot_ts TEXT, feature_inputs_ingested_at TEXT, "
                      "scored_at TEXT, intake_event_id TEXT, model_version TEXT, model_run_id TEXT, "
                      "predicted_triage_acuity TEXT, raw_max_probability TEXT")
            db.execute("CREATE TABLE triage_predictions(" + shared + ")")
            db.execute("CREATE TABLE triage_vital_prediction_history(" + shared
                       + ", vital_event_id TEXT, latest_vital_ts TEXT, scoring_job_run_id TEXT)")
            db.execute("INSERT INTO triage_predictions VALUES(?,?,?,?,?,?,?,?,?,?)", (
                "evaluation-only", "encounter-1", "2026-11-01T11:00:00Z", "2026-11-01T11:01:00Z",
                "2026-11-01T11:02:00Z", "intake-1", "19", "synthetic-model-run", "4", "0.8"))
            db.execute("INSERT INTO triage_vital_prediction_history VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                "evaluation-only", "encounter-1", "2026-11-01T12:00:00Z", "2026-11-01T12:01:00Z",
                "2026-11-01T12:02:00Z", "intake-1", "19", "synthetic-model-run", "2", "0.7",
                "vital-1", "2026-11-01T12:00:00Z", "selected-run"))
            values = [dict(row) for row in db.execute(query, {"scoring_job_run_id": "selected-run"})]
        self.assertEqual(values, [pair()])
        result = EVALUATE(values, [label(values[0])], training())["by_model"][0]
        self.assertEqual(result["revision_ordinal_mae"], 0)
        self.assertEqual(result["pairs_with_complete_feature_provenance"], 1)


if __name__ == "__main__":
    unittest.main()


class VitalEvidenceStrictness(unittest.TestCase):
    def test_nonnumeric_model_version_and_padded_run_are_rejected(self):
        for fields in ({'intake_model_version':'Champion','revision_model_version':'Champion'},
                       {'intake_model_run_id':' padded ','revision_model_run_id':' padded '}):
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, 'model lineage'):
                EVALUATE([{**pair(), **fields}], [])

    def test_padded_intake_events_cannot_become_complete_provenance(self):
        with self.assertRaisesRegex(ValueError, 'intake feature event'):
            EVALUATE([{**pair(), 'intake_event_id':' intake-1 '}], [])

    def test_impossibly_small_five_class_max_probability_is_rejected(self):
        with self.assertRaisesRegex(ValueError, 'confidence'):
            EVALUATE([{**pair(), 'intake_raw_max_probability':'0.19'}], [])

    def test_metrics_require_equal_length_supported_labels(self):
        metric = EVALUATOR['classification_metrics']
        for expected, observed in (([1,2],[1]), ([8],[1]), ([1],[False])):
            with self.subTest(observed=observed), self.assertRaises(ValueError):
                metric(expected, observed)

    def test_padded_review_attribution_is_rejected(self):
        with self.assertRaisesRegex(ValueError, 'independent review'):
            EVALUATE([pair()], [{**label(pair()), 'review_id':' reviewer '}])
