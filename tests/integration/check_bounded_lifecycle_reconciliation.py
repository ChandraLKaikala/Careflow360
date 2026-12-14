"""Generated local Spark SQL checks for the inactive lifecycle reconciliation.

No Delta/checkpoint/native behavior is certified. The FQN adapter maps only
explicit generated local temp views; all set comparisons execute in real Spark.
"""
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path
import sys

from pyspark.sql import SparkSession
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import bounded_state_lifecycle as lifecycle


def main():
    module_path = ROOT / "scripts/bounded_state_lifecycle.py"
    module_digest = hashlib.sha256(module_path.read_bytes()).hexdigest()
    spark = (SparkSession.builder.master("local[2]").appName("careflow-lifecycle-generated-reconciliation")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    schema = T.StructType([
        T.StructField("event_id", T.StringType()), T.StructField("patient_id", T.StringType()),
        T.StructField("encounter_id", T.StringType()), T.StructField("event_ts", T.TimestampType()),
        T.StructField("_ingest_ts", T.TimestampType()), T.StructField("_source_file", T.StringType()),
        T.StructField("triage_acuity", T.IntegerType()), T.StructField("age", T.IntegerType()),
        T.StructField("event_type", T.StringType()), T.StructField("chief_complaint_raw", T.StringType()),
        T.StructField("value", T.DoubleType()),
    ])
    start = datetime(2026, 1, 1)
    def row(identity, day=0, ingest=None, value=None):
        when = start + timedelta(days=day)
        return (identity, "generated-patient", "generated-encounter", when,
                ingest or when, "generated.json", 2, 45, "A01_ADMIT", "generated complaint", value)
    first, later = row("initial", value=None), row("new", 4, value=5.0)
    duplicate = (*first[:4], start + timedelta(hours=8), "replayed-copy.json", *first[6:])
    invalid = (None, *first[1:])
    base = {s: [first, later, duplicate, invalid] for s in lifecycle.STREAMS}
    accepted = {s: [first, later] for s in lifecycle.STREAMS}
    contract = {"catalog": "workspace", "legacy_schema": "generated_legacy", "candidate_schema": "generated_state_v2"}
    frames, names = {}, {}
    def install(bronze, silver, altered_type=False):
        for stream in lifecycle.STREAMS:
            for kind, rows in (("bronze", bronze[stream]), ("silver", silver[stream])):
                full = f"workspace.{'generated_legacy' if kind == 'bronze' else 'generated_state_v2'}.{kind}_{stream}"
                local = f"careflow_lifecycle_{kind}_{stream}"
                frame = spark.createDataFrame(rows, schema)
                if altered_type and kind == "silver" and stream == "adt":
                    frame = frame.withColumn("age", frame.age.cast("bigint"))
                frame.createOrReplaceTempView(local)
                frames[full], names[full] = frame, local
    def cli(*command):
        assert command[:2] == ("tables", "get")
        return {"columns": [{"name": field.name, "type_text": field.dataType.simpleString()}
                            for field in frames[command[2]].schema.fields]}
    def query(statement):
        for full, local in names.items():
            statement = statement.replace(full, local)
        return [list(row) for row in spark.sql(statement).collect()]
    outcomes = []
    try:
        install(base, accepted)
        result = lifecycle.reconcile_retained_history(cli, query, contract)
        assert all(v["repeated"] == 1 and v["conflicting"] == 0 and v["bronze"] == v["candidate"] == 2 for v in result.values())
        outcomes.append("null payload, invalid keys and metadata-only duplicate preserve exact business coverage")
        for label, bronze, silver, altered in (
            ("missing genuine beyond-watermark event is rejected", {**base, "adt": [*base["adt"], row("late-history", -2, start + timedelta(days=6))]}, accepted, False),
            ("changed-time reuse of a permanent identity is rejected", {**base, "adt": [*base["adt"], row("initial", 8)]}, accepted, False),
            ("candidate-only payload is rejected", base, {**accepted, "adt": [*accepted["adt"], row("unretained", 2)]}, False),
            ("revised vital history must not disappear", {**base, "vitals": [*base["vitals"], row("vital-revision", 5, value=145.0)]}, accepted, False),
            ("implicit non-money field coercion is rejected before set comparison", base, accepted, True),
        ):
            install(bronze, silver, altered)
            try:
                lifecycle.reconcile_retained_history(cli, query, contract)
            except ValueError:
                outcomes.append(label)
            else:
                raise AssertionError(label)
        assert hashlib.sha256(module_path.read_bytes()).hexdigest() == module_digest, "Source changed during Spark validation"
        print(json.dumps({"execution_class": "LOCAL_GENERATED_SPARK_SQL", "spark_version": spark.version,
                          "cases_passed": len(outcomes), "cases": outcomes,
                          "module_sha256": module_digest,
                          "native_or_delta_or_checkpoint_cases": 0}, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
