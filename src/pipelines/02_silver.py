"""
CareFlow360 Silver Layer — Cleansed & Enriched Events
======================================================

Medallion Architecture: Bronze → Silver → Gold

The SILVER layer transforms raw bronze events into cleansed, deduplicated,
enriched, and SCD2-tracked streaming tables. Key operations:

  - Deduplication via watermark + dropDuplicates on event_id
  - Data quality validation (expect_or_drop on acuity, age ranges, event types)
  - Derived columns: shock_index, pulse_pressure, operational_alert_flag
  - Quarantine table captures rejected records for DQ investigation
  - AUTO CDC with SCD Type 2 for patient location history

All tables are created in the SDP pipeline working schema (careflow360).
Presentation views in workspace.careflow360_silver expose these to consumers.

Author: CareFlow360 Team
"""

import re

from pyspark import pipelines as dp
from pyspark.sql import functions as F


# Keep managed checkpoint state across accidental full-refresh requests.
CHECKPOINT_TABLE_PROPERTIES = {"pipelines.reset.allowed": "false"}
# CF360-005: Liquid clustering for Silver streaming tables
_SILVER_TABLE_PROPS = {
    "delta.feature.allowColumnDefaults": "supported",
    "delta.clusteringKeys": "patient_id,event_id",
}
PLAUSIBLE_EVENT_TIME = "event_ts IS NOT NULL AND _ingest_ts IS NOT NULL AND event_ts <= _ingest_ts + INTERVAL 5 MINUTES"
VALID_EVENT_KEYS = " AND ".join(
    f"{key} IS NOT NULL AND length(trim({key})) > 0"
    for key in ("event_id", "patient_id", "encounter_id")
)
STATE_PROFILE = spark.conf.get("careflow.streaming_state_profile", "legacy")
SCHEMA = spark.conf.get("careflow.schema", "careflow360")
CATALOG = spark.conf.get("careflow.catalog", "workspace")
BRONZE_SOURCE_SCHEMA = spark.conf.get("careflow.bronze_source_schema", "")
# CF360-004: Configurable watermark delay for late-arriving events (Free Edition default: 1 day)
WATERMARK_DELAY = spark.conf.get("careflow.watermark_delay", "1 day")
if BRONZE_SOURCE_SCHEMA and (
    STATE_PROFILE != "isolated_v2"
    or BRONZE_SOURCE_SCHEMA == SCHEMA
    or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", BRONZE_SOURCE_SCHEMA)
):
    raise ValueError("External Bronze seeding is only supported by a fresh isolated v2 pipeline")
if STATE_PROFILE not in ("legacy", "isolated_v2"):
    raise ValueError("Unknown CareFlow streaming state profile")
if STATE_PROFILE == "isolated_v2" and not SCHEMA.endswith("_state_v2"):
    raise ValueError("The v2 operators require a fresh isolated *_state_v2 schema and pipeline")


def deduplicated_event_stream(table_name):
    if BRONZE_SOURCE_SCHEMA:
        # Seed from the already-committed Bronze Delta snapshot while retaining
        # ingestion timestamps and source-file evidence. Event-time ordering
        # protects historical rows before the first streaming watermark.
        stream = (spark.readStream.option("withEventTimeOrder", "true")
                  .table(f"{CATALOG}.{BRONZE_SOURCE_SCHEMA}.{table_name}"))
    else:
        stream = spark.readStream.table(table_name)
    # CF360-004: Use configurable watermark delay
    stream = (stream.where(PLAUSIBLE_EVENT_TIME).where(VALID_EVENT_KEYS)
              .withWatermark("event_ts", WATERMARK_DELAY))
    if STATE_PROFILE == "isolated_v2":
        # Beyond-watermark records remain in committed Bronze; never reset the
        # production checkpoint to recover them. See docs/REPLAY_RECOVERY.md.
        return stream.dropDuplicatesWithinWatermark(["event_id"])
    return stream.dropDuplicates(["event_id"])


def adt_sequence():
    if STATE_PROFILE == "legacy":
        return F.col("event_ts")
    precedence = (F.when(F.col("event_type") == "A03_DISCHARGE", 3)
                  .when(F.col("event_type") == "A02_TRANSFER", 2).otherwise(1))
    return F.struct(F.col("event_ts"), precedence.alias("adt_precedence"), F.col("event_id"))


# ---------------------------------------------------------------------------
# Silver triage — validated, deduplicated, enriched ED triage events
# ---------------------------------------------------------------------------

@dp.table(name="silver_triage", comment="Validated and enriched ED triage events.", table_properties={**CHECKPOINT_TABLE_PROPERTIES, **_SILVER_TABLE_PROPS})
@dp.expect_or_drop("valid_acuity", "triage_acuity BETWEEN 1 AND 5")
@dp.expect_or_drop("age_in_demo_range", "age BETWEEN 0 AND 120")
def silver_triage():
    df = (
        deduplicated_event_stream("bronze_triage")
    )
    return (
        df
        .withColumn("shock_index", F.when(F.col("systolic_bp") > 0, F.col("heart_rate") / F.col("systolic_bp")))
        .withColumn("pulse_pressure", F.col("systolic_bp") - F.col("diastolic_bp"))
        .withColumn("arrival_date", F.to_date("event_ts"))
        .withColumn("arrival_hour_event", F.hour("event_ts"))
        .withColumn("data_quality_status", F.lit("accepted"))
    )


# ---------------------------------------------------------------------------
# Quarantine — rejected triage records with rejection reasons for DQ ops
# ---------------------------------------------------------------------------

@dp.materialized_view(
    name="silver_triage_quarantine",
    comment="Rejected triage records retained for data-quality investigation rather than silently discarded.",
    table_properties=_SILVER_TABLE_PROPS,
)
def silver_triage_quarantine():
    source = f"{CATALOG}.{BRONZE_SOURCE_SCHEMA}.bronze_triage" if BRONZE_SOURCE_SCHEMA else "bronze_triage"
    df = spark.read.table(source)
    invalid = (
        (~F.expr(VALID_EVENT_KEYS))
        | F.col("event_ts").isNull()
        | (~F.expr(PLAUSIBLE_EVENT_TIME))
        | F.col("triage_acuity").isNull()
        | (~F.col("triage_acuity").between(1, 5))
        | F.col("age").isNull()
        | (~F.col("age").between(0, 120))
    )
    return (
        df.where(invalid)
        .withColumn(
            "rejection_reason",
            F.when(F.col("event_id").isNull() | (F.length(F.trim("event_id")) == 0), F.lit("missing_event_id"))
            .when(F.col("patient_id").isNull() | (F.length(F.trim("patient_id")) == 0), F.lit("missing_patient_id"))
            .when(F.col("encounter_id").isNull() | (F.length(F.trim("encounter_id")) == 0), F.lit("missing_encounter_id"))
            .when(F.col("event_ts").isNull(), F.lit("missing_event_ts"))
            .when(~F.expr(PLAUSIBLE_EVENT_TIME), F.lit("implausible_event_time"))
            .when(F.col("triage_acuity").isNull(), F.lit("missing_triage_acuity"))
            .when(~F.col("triage_acuity").between(1, 5), F.lit("invalid_triage_acuity"))
            .when(F.col("age").isNull(), F.lit("missing_age"))
            .when(~F.col("age").between(0, 120), F.lit("invalid_age"))
            .otherwise(F.lit("unknown")),
        )
    )


# All-stream rejection evidence is rebuilt from retained Bronze, independently
# of the watermark and deduplication state. Do not call a late but valid event a
# quality rejection merely because it is absent from a streaming Silver table.
# CF360-005: Liquid clustering for rejection evidence table
_REJECTION_TABLE_PROPS = {
    "delta.feature.allowColumnDefaults": "supported",
    "delta.clusteringKeys": "event_stream,event_id",
}

def rejection_rules(stream):
    rules = [
        (f"missing_{key}", f"{key} IS NULL OR length(trim({key})) = 0")
        for key in ("event_id", "patient_id", "encounter_id")
    ]
    rules.extend([
        ("missing_event_ts", "event_ts IS NULL"),
        ("missing_ingest_ts", "_ingest_ts IS NULL"),
        ("implausible_event_time", "event_ts > _ingest_ts + INTERVAL 5 MINUTES"),
    ])
    if stream == "triage":
        rules.extend([
            ("missing_triage_acuity", "triage_acuity IS NULL"),
            ("invalid_triage_acuity", "triage_acuity NOT BETWEEN 1 AND 5"),
            ("missing_age", "age IS NULL"),
            ("invalid_age", "age NOT BETWEEN 0 AND 120"),
        ])
    elif stream == "adt":
        rules.append(("invalid_adt_event", "event_type IS NULL OR event_type NOT IN ('A01_ADMIT','A02_TRANSFER','A03_DISCHARGE')"))
    elif stream == "chief_complaints":
        rules.append(("missing_complaint", "chief_complaint_raw IS NULL OR length(trim(chief_complaint_raw)) = 0"))
    elif stream != "vitals":
        raise ValueError("Unknown CareFlow rejection stream")
    return rules


@dp.materialized_view(
    name="silver_event_rejections",
    comment="All known quality reasons for retained Bronze events excluded by Silver; source metadata only, without raw complaint text.",
    table_properties=_REJECTION_TABLE_PROPS,
)
def silver_event_rejections():
    rejected = None
    for stream in ("triage", "vitals", "adt", "chief_complaints"):
        source = f"{CATALOG}.{BRONZE_SOURCE_SCHEMA}.bronze_{stream}" if BRONZE_SOURCE_SCHEMA else f"bronze_{stream}"
        reasons = F.filter(
            F.array(*[F.when(F.expr(predicate), F.lit(reason))
                      for reason, predicate in rejection_rules(stream)]),
            lambda reason: reason.isNotNull(),
        )
        evidence = (spark.read.table(source)
                    .withColumn("rejection_reasons", reasons)
                    .where(F.size("rejection_reasons") > 0)
                    .select(F.lit(stream).alias("event_stream"), "event_id", "patient_id",
                            "encounter_id", "event_ts", "_ingest_ts", "_source_file",
                            "rejection_reasons"))
        rejected = evidence if rejected is None else rejected.unionByName(evidence)
    return rejected


# ---------------------------------------------------------------------------
# Silver vitals — deduplicated bedside monitoring with operational alert flags
# ---------------------------------------------------------------------------

@dp.table(name="silver_vitals", comment="Deduplicated bedside vitals with operational demo flags.", table_properties={**CHECKPOINT_TABLE_PROPERTIES, **_SILVER_TABLE_PROPS})
@dp.expect_or_drop("vital_ids", "event_id IS NOT NULL AND patient_id IS NOT NULL")
def silver_vitals():
    df = (
        deduplicated_event_stream("bronze_vitals")
    )
    # These broad thresholds are for a synthetic operations demo only; they are not medical guidance.
    return (
        df
        .withColumn(
            "operational_alert_flag",
            (F.col("spo2") < 90)
            | (F.col("heart_rate") > 130)
            | (F.col("heart_rate") < 45)
            | (F.col("systolic_bp") < 85)
            | (F.col("temperature_c") > 39.5)
            | (F.col("fall_detected") == F.lit(True)),
        )
        .withColumn("vital_date", F.to_date("event_ts"))
    )


# ---------------------------------------------------------------------------
# Silver ADT — deduplicated admission/transfer/discharge events
# ---------------------------------------------------------------------------

@dp.table(name="silver_adt", comment="Deduplicated hospital admission/transfer/discharge event stream.", table_properties={**CHECKPOINT_TABLE_PROPERTIES, **_SILVER_TABLE_PROPS})
@dp.expect_or_drop("valid_adt_event", "event_type IN ('A01_ADMIT','A02_TRANSFER','A03_DISCHARGE')")
def silver_adt():
    return (
        deduplicated_event_stream("bronze_adt")
        .withColumn("event_date", F.to_date("event_ts"))
    )


# ---------------------------------------------------------------------------
# Silver chief complaints — cleaned ED chief-complaint text
# ---------------------------------------------------------------------------

@dp.table(name="silver_chief_complaints", comment="Cleaned ED chief-complaint text.", table_properties={**CHECKPOINT_TABLE_PROPERTIES, **_SILVER_TABLE_PROPS})
@dp.expect_or_drop("complaint_present", "chief_complaint_raw IS NOT NULL AND length(trim(chief_complaint_raw)) > 0")
def silver_chief_complaints():
    return (
        deduplicated_event_stream("bronze_chief_complaints")
        .withColumn("chief_complaint_clean", F.lower(F.trim("chief_complaint_raw")))
    )


# ---------------------------------------------------------------------------
# AUTO CDC — SCD Type 2 patient location/event history
# Tracks changes to patient location (department, bed) over time.
# ---------------------------------------------------------------------------

# CF360-005: Liquid clustering for SCD2 history table
_SCD2_TABLE_PROPS = {
    "delta.feature.allowColumnDefaults": "supported",
    "delta.clusteringKeys": "patient_id,encounter_id",
}

dp.create_streaming_table(
    name="silver_patient_location_history",
    comment="SCD Type 2 patient location/event history built with AUTO CDC.",
    table_properties={**CHECKPOINT_TABLE_PROPERTIES, **_SCD2_TABLE_PROPS},
)

# Keep timestamp sequencing compatible with the existing SCD2 history table.
dp.create_auto_cdc_flow(
    target="silver_patient_location_history",
    source="silver_adt",
    keys=["patient_id", "encounter_id"],
    sequence_by=adt_sequence(),
    ignore_null_updates=False,
    except_column_list=[
        "operation",
        "_ingest_ts",
        "_source_file",
        "event_date",
    ],
    stored_as_scd_type="2",
)
