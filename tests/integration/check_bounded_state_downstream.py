"""Generated local stream-to-Gold parity; not native Lakeflow/AUTO CDC proof."""
import argparse
import ast
from datetime import datetime, timedelta, timezone
from functools import wraps
import hashlib
import json
from pathlib import Path
import platform
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F, types as T, Window


class LocalExpectations:
    """Apply declared row predicates locally; native expectation telemetry is absent."""
    def table(self, **_):
        return lambda function: function

    materialized_view = table

    def expect_or_drop(self, name, expression):
        def decorate(function):
            @wraps(function)
            def filtered():
                return function().where(expression)
            return filtered
        return decorate


def load_functions(path, scope, constants=()):
    nodes = []
    for node in ast.parse(path.read_text()).body:
        if isinstance(node, ast.FunctionDef):
            nodes.append(node)
        elif isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id in constants for target in node.targets):
            nodes.append(node)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), scope)


def main(evidence_path):
    root = Path(__file__).resolve().parents[2]
    spark = (SparkSession.builder.master("local[1]").appName("careflow-bounded-downstream")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    base = datetime.now(timezone.utc).replace(microsecond=0, tzinfo=None) - timedelta(hours=4)

    def event(identifier, patient, encounter, hour, **payload):
        return {"event_id": identifier, "patient_id": patient, "encounter_id": encounter,
                "event_ts": base + timedelta(hours=hour), "_ingest_ts": base + timedelta(hours=4),
                "_source_file": "generated-retained-history.json", "source": "generated-parity", **payload}

    physiology = {"systolic_bp": 120, "diastolic_bp": 80, "heart_rate": 70,
                  "respiratory_rate": 16, "temperature_c": 37.0, "spo2": 98}
    triage = [event(f"t-{encounter}", patient, encounter, hour, arrival_mode="walk-in", arrival_hour=9,
                    arrival_day="Monday", age=age, sex="F", gcs_total=15, pain_score=3,
                    num_prior_visits=2, triage_acuity=3, **physiology)
              for patient, encounter, hour, age in (("return", "old", -2, 40), ("return", "new", 1, 40),
                                                    ("active", "active", 0, 70), ("bad", "bad", 0, 150))]
    vitals = [event("v-old", "return", "old", -1.8, **{**physiology, "heart_rate": 150, "spo2": 85}, fall_detected=False),
              event("v-new", "return", "new", 1.5, **physiology, fall_detected=False),
              event("v-active", "active", "active", 1.5, **{**physiology, "heart_rate": 140}, fall_detected=False)]
    complaints = [event(f"c-{encounter}", patient, encounter, hour, chief_complaint_raw=text)
                  for patient, encounter, hour, text in (("return", "old", -2, " OLD COMPLAINT "),
                                                         ("return", "new", 1, " Knee pain "),
                                                         ("active", "active", 0, " Dizziness "))]
    transitions = [("old-admit", "return", "old", -2, "A01_ADMIT", "Emergency"),
                   ("old-late-transfer", "return", "old", -1.5, "A02_TRANSFER", "Ward"),
                   ("old-discharge", "return", "old", -1, "A03_DISCHARGE", "Ward"),
                   ("new-admit", "return", "new", 1, "A01_ADMIT", "Emergency"),
                   ("new-transfer", "return", "new", 2, "A02_TRANSFER", "ICU"),
                   ("new-discharge", "return", "new", 2, "A03_DISCHARGE", "ICU"),
                   ("active-admit", "active", "active", 0, "A01_ADMIT", "Emergency"),
                   ("active-transfer", "active", "active", 1, "A02_TRANSFER", "ICU")]
    # Reverse arrival order, retaining a valid older transfer and equal-time tie.
    adt = [event(identity, patient, encounter, hour, event_type=kind, department=department,
                 bed_id=f"bed-{encounter}", operation="UPSERT")
           for identity, patient, encounter, hour, kind, department in reversed(transitions)]
    fixtures = {"triage": triage, "vitals": vitals, "adt": adt, "chief_complaints": complaints}
    schemas = {"T": T}
    schema_nodes = [node for node in ast.parse((root / "src/pipelines/01_bronze.py").read_text()).body
                    if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name)
                       and target.id in {"triage_schema", "vitals_schema", "adt_schema", "chief_schema"}
                       for target in node.targets)]
    exec(compile(ast.Module(body=schema_nodes, type_ignores=[]), "actual-bronze-schemas", "exec"), schemas)
    contracts = {stream: T.StructType(schemas[f"{'chief' if stream == 'chief_complaints' else stream}_schema"].fields +
                 [T.StructField("_ingest_ts", T.TimestampType()), T.StructField("_source_file", T.StringType())])
                 for stream in fixtures}
    views = {}
    load_functions(root / "src/notebooks/03_create_views.py", views)
    history_sql = views["deterministic_location_history_sql"]
    snapshots, output_schemas, metrics = {}, {}, {}

    def capture(frame, *, omit=()):
        if omit:
            frame = frame.drop(*omit)
        rows = frame.collect()
        assert len(rows) <= 100, "Fixture unexpectedly exceeded its bounded driver budget"
        return sorted(json.dumps(row.asDict(recursive=True), sort_keys=True, default=str) for row in rows)

    try:
        with TemporaryDirectory(prefix="careflow-downstream-") as directory:
            temporary = Path(directory)
            for profile in ("legacy", "isolated_v2"):
                scope = {"spark": spark, "F": F, "dp": LocalExpectations(), "STATE_PROFILE": profile,
                         "BRONZE_SOURCE_SCHEMA": "", "CATALOG": "workspace"}
                load_functions(root / "src/pipelines/02_silver.py", scope,
                               {"CHECKPOINT_TABLE_PROPERTIES", "PLAUSIBLE_EVENT_TIME", "VALID_EVENT_KEYS"})
                input_dirs, outputs, metrics[profile] = {}, {}, {}
                for stream, records in fixtures.items():
                    incoming = temporary / profile / stream / "input"
                    incoming.mkdir(parents=True)
                    # Exact duplicate delivery preserves the original business payload.
                    (incoming / "records.json").write_text("".join(json.dumps(row, default=str) + "\n"
                                                              for row in [*records, records[0]]))
                    input_dirs[stream] = incoming
                    spark.readStream.schema(contracts[stream]).json(str(incoming)).createOrReplaceTempView(f"bronze_{stream}")
                    output = temporary / profile / stream / "output"
                    def update():
                        query = (scope[f"silver_{stream}"]().writeStream.format("parquet")
                                 .option("checkpointLocation", str(temporary / profile / stream / "checkpoint"))
                                 .trigger(availableNow=True).start(str(output)))
                        assert query.awaitTermination(80), query.status
                        return query
                    update()
                    # Resume the same disposable checkpoint. Replayed identities
                    # stay unchanged; a revised measurement has its own event ID.
                    incremental = [records[0]]
                    if stream == "vitals":
                        incremental.append(event("v-active-revised", "active", "active", 3.5,
                                                 **{**physiology, "heart_rate": 145}, fall_detected=False))
                    (incoming / "incremental.json").write_text("".join(json.dumps(row, default=str) + "\n"
                                                                       for row in incremental))
                    query = update()
                    operators = [operator for batch in query.recentProgress for operator in batch["stateOperators"]]
                    assert operators
                    metrics[profile][stream] = {key: operators[-1][key] for key in ("numRowsTotal", "memoryUsedBytes")}
                    outputs[f"silver_{stream}"] = spark.read.parquet(str(output))
                # Gold and quarantine consume committed batch snapshots, not a
                # streaming temporary view. No permanent catalog/table is created.
                for stream, incoming in input_dirs.items():
                    spark.read.schema(contracts[stream]).json(str(incoming)).createOrReplaceTempView(f"bronze_{stream}")
                for name, frame in outputs.items():
                    frame.createOrReplaceTempView(name)
                for name in ("silver_triage_quarantine", "silver_event_rejections"):
                    outputs[name] = scope[name]()
                    outputs[name].createOrReplaceTempView(name)
                gold_scope = {"spark": spark, "F": F, "Window": Window, "dp": LocalExpectations(),
                              "BRONZE_ADT_SOURCE": "bronze_adt"}
                load_functions(root / "src/pipelines/03_gold.py", gold_scope,
                               {"PLAUSIBLE_EVENT_TIME", "OPERATIONAL_EVENT_TIME", "OPERATIONAL_EVENT_KEYS"})
                for name in ("gold_patient_360", "gold_hospital_command_center", "gold_department_hourly",
                             "gold_live_alerts", "gold_triage_training"):
                    computed = gold_scope[name]()
                    rows = computed.collect()
                    assert len(rows) <= 100
                    outputs[name] = spark.createDataFrame(rows, computed.schema)
                    outputs[name].createOrReplaceTempView(name)
                outputs["normalized_cdc"] = spark.sql(history_sql("silver_adt"))
                snapshots[profile] = {name: capture(frame, omit=("snapshot_ts",) if name == "gold_hospital_command_center" else ())
                                      for name, frame in outputs.items()}
                output_schemas[profile] = {name: frame.schema.json() for name, frame in outputs.items()}
                patient = {row.patient_id: row.asDict() for row in outputs["gold_patient_360"].collect()}
                assert set(patient) == {"return", "active"}
                assert patient["return"]["encounter_id"] == "new"
                assert patient["return"]["latest_heart_rate"] == 70 and patient["return"]["chief_complaint_clean"] == "knee pain"
                assert patient["return"]["current_adt_event"] == "A03_DISCHARGE" and not patient["return"]["is_currently_admitted"]
                assert patient["active"]["latest_heart_rate"] == 145
                assert outputs["silver_vitals"].count() == 4
                kpi = outputs["gold_hospital_command_center"].first()
                assert (kpi.active_patients, kpi.icu_patients, kpi.operational_alert_patients) == (1, 1, 1)
                assert outputs["gold_live_alerts"].first().patient_id == "active"
                features = outputs["gold_triage_training"].collect()
                assert len(features) == 3 and {(row.patient_id, row.encounter_id) for row in features} == {
                    ("return", "old"), ("return", "new"), ("active", "active")}
                history = outputs["normalized_cdc"].orderBy("patient_id", "encounter_id", "__START_AT", "event_id").collect()
                assert len(history) == 8
                assert sum(row["__END_AT"] is None for row in history) == 3
                assert all(row["__END_AT"] is None or row["__END_AT"] >= row["__START_AT"] for row in history)
                assert next(row for row in history if row.event_id == "new-transfer")["__END_AT"] == next(
                    row for row in history if row.event_id == "new-discharge")["__START_AT"]
                print(f"{profile}: four actual local streams, 11 Silver/Gold outputs and normalized ADT intervals verified", flush=True)
            assert snapshots["legacy"] == snapshots["isolated_v2"], "Complete retained-input output multisets differ"
            assert output_schemas["legacy"] == output_schemas["isolated_v2"], "Published output schemas differ"
            evidence = {"execution": "LOCAL_GENERATED_SPARK_NOT_NATIVE_LAKEFLOW", "python": platform.python_version(),
                        "spark": spark.version, "fixture_base_utc": base.isoformat(), "status": "PASS",
                        "output_counts": {name: len(rows) for name, rows in snapshots["legacy"].items()},
                        "all_output_multisets_equal": True, "state_metrics": metrics,
                        "all_output_schemas_equal": True, "all_four_checkpoints_restarted": True,
                        "replayed_event_ids_suppressed": True, "revised_vital_preserves_prior_event": True,
                        "output_schema_sha256": {name: hashlib.sha256(schema.encode()).hexdigest()
                                                  for name, schema in output_schemas["legacy"].items()},
                        "patient_360_patients": 2, "triage_feature_encounters": 3,
                        "equal_time_discharge_wins": True, "return_encounter_does_not_borrow_old_vitals": True,
                        "source_sha256": [{"path": name, "sha256": hashlib.sha256((root / name).read_bytes()).hexdigest()}
                            for name in ("src/pipelines/01_bronze.py", "src/pipelines/02_silver.py", "src/pipelines/03_gold.py",
                                         "src/notebooks/03_create_views.py", "tests/integration/check_bounded_state_downstream.py")],
                        "limitations": "Declared expectations were applied as local Spark filters. Normalized intervals use the actual presentation SQL, not managed AUTO CDC. No Unity Catalog, Delta checkpoint, native dashboard/Genie, ML registry, permissions or Free Edition quota was exercised."}
            with evidence_path.open("x") as output:
                json.dump(evidence, output, indent=2)
                output.write("\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-json", type=Path, required=True)
    main(parser.parse_args().evidence_json)
