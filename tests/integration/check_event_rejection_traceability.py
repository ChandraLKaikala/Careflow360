"""Run the production rejection projection on disposable local Spark views.

Requires PySpark 3.5+ and Java. This is not managed Lakeflow acceptance.
"""
import ast
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


ROOT = Path(__file__).resolve().parents[2]


def main():
    spark = (SparkSession.builder.master("local[1]").appName("careflow-rejection-fixture")
             .config("spark.driver.bindAddress", "127.0.0.1").config("spark.driver.host", "127.0.0.1")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        schema = ("event_id STRING, patient_id STRING, encounter_id STRING, event_ts TIMESTAMP, "
                  "_ingest_ts TIMESTAMP, _source_file STRING, triage_acuity INT, age INT, "
                  "event_type STRING, chief_complaint_raw STRING")
        now = datetime(2026, 12, 10, 12)
        valid = ("valid", "patient", "encounter", now, now, "fixture.json", 3, 42,
                 "A01_ADMIT", "synthetic complaint")
        late = ("valid-late", "patient", "encounter", now - timedelta(days=4), now,
                "fixture.json", 3, 42, "A01_ADMIT", "synthetic complaint")
        invalid = (" ", "", None, now + timedelta(minutes=6), now, "rejected.json",
                   8, -1, "unknown", " ")
        for stream in ("triage", "vitals", "adt", "chief_complaints"):
            spark.createDataFrame([valid, late, invalid], schema).createOrReplaceTempView("bronze_" + stream)
        nodes = [node for node in ast.parse((ROOT / "src/pipelines/02_silver.py").read_text(encoding="utf-8")).body
                 if getattr(node, "name", None) in {"rejection_rules", "silver_event_rejections"}]
        for node in nodes:
            node.decorator_list = []
        scope = {"spark": spark, "F": F, "CATALOG": "workspace", "BRONZE_SOURCE_SCHEMA": ""}
        exec(compile(ast.Module(body=nodes, type_ignores=[]), "rejection_projection", "exec"), scope)
        evidence = scope["silver_event_rejections"]()
        rows = {row.event_stream: row.asDict() for row in evidence.collect()}
        assert set(rows) == {"triage", "vitals", "adt", "chief_complaints"}, rows
        common = {"missing_event_id", "missing_patient_id", "missing_encounter_id", "implausible_event_time"}
        assert set(rows["triage"]["rejection_reasons"]) == common | {"invalid_triage_acuity", "invalid_age"}
        assert set(rows["vitals"]["rejection_reasons"]) == common
        assert set(rows["adt"]["rejection_reasons"]) == common | {"invalid_adt_event"}
        assert set(rows["chief_complaints"]["rejection_reasons"]) == common | {"missing_complaint"}
        assert all(row["_source_file"] == "rejected.json" for row in rows.values())
        assert "chief_complaint_raw" not in evidence.columns
        print("Local Spark: four rejected rows retain all reasons and source identity; valid late events remain unlabelled.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
