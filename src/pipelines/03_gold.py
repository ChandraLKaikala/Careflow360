"""
CareFlow360 Gold Layer — Analytics-Ready Aggregates & ML Features
==================================================================

Medallion Architecture: Bronze → Silver → Gold

The GOLD layer creates business-ready materialized views for dashboards,
Genie, ML training, and AI Search. All gold tables are materialized views
built from silver-layer streaming tables.

Key outputs:
  - gold_patient_360: Latest operational snapshot per patient
  - gold_hospital_command_center: Single-row KPI summary for dashboards
  - gold_department_hourly: Hourly ADT event counts by department
  - gold_live_alerts: Patients with active operational vital alerts
  - gold_triage_training: Curated feature table for ML model training

Note: triage_predictions and policy_chunks are physical tables created
by notebooks 04_train_triage_model and 05_create_policy_docs in the
workspace.careflow360_gold presentation schema. The unified quickstart
uses gold_triage_predictions and gold_policy_chunks instead.

All pipeline tables are in the SDP working schema (careflow360).
Presentation views in workspace.careflow360_gold expose them to consumers.

Author: CareFlow360 Team
"""

import re

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

PLAUSIBLE_EVENT_TIME = "event_ts IS NOT NULL AND _ingest_ts IS NOT NULL AND event_ts <= _ingest_ts + INTERVAL 5 MINUTES"
# An ingest-time tolerance is not permission to show future events as current.
OPERATIONAL_EVENT_TIME = PLAUSIBLE_EVENT_TIME + " AND event_ts <= current_timestamp()"
OPERATIONAL_EVENT_KEYS = " AND ".join(
    f"{key} IS NOT NULL AND length(trim({key})) > 0"
    for key in ("event_id", "patient_id", "encounter_id")
)
CATALOG = spark.conf.get("careflow.catalog", "workspace")
SCHEMA = spark.conf.get("careflow.schema", "careflow360")
STATE_PROFILE = spark.conf.get("careflow.streaming_state_profile", "legacy")
BRONZE_SOURCE_SCHEMA = spark.conf.get("careflow.bronze_source_schema", "")
if BRONZE_SOURCE_SCHEMA and (
    STATE_PROFILE != "isolated_v2"
    or not SCHEMA.endswith("_state_v2")
    or BRONZE_SOURCE_SCHEMA == SCHEMA
    or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", BRONZE_SOURCE_SCHEMA)
):
    raise ValueError("External Bronze seeding is only supported by a fresh isolated v2 pipeline")
BRONZE_ADT_SOURCE = f"{CATALOG}.{BRONZE_SOURCE_SCHEMA}.bronze_adt" if BRONZE_SOURCE_SCHEMA else "bronze_adt"



def latest_per_patient(table_name, selected=None, partition_cols=("patient_id",), eligible_keys=None):
    """Latest record by patient or encounter, with event_id as a stable tiebreaker.

    The current encounter's vitals and complaints must never be borrowed from
    a different encounter of the same returning patient.
    """
    df = spark.read.table(table_name).where(OPERATIONAL_EVENT_TIME).where(OPERATIONAL_EVENT_KEYS)
    if eligible_keys is not None:
        # Filter whole encounter partitions before ranking; never filter individual events.
        df = df.join(eligible_keys.select(*partition_cols), list(partition_cols), "left_semi")
    w = Window.partitionBy(*partition_cols).orderBy(
        F.col("event_ts").desc(), F.col("event_id").desc()
    )
    out = df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    return out.select(*selected) if selected else out


def reconcile_latest_adt():
    # Reconcile the current operational location from keyed Bronze events.
    # AUTO CDC history retains its timestamp checkpoint and table schema.
    # An equal-time discharge supersedes a transfer or admission.
    event_priority = (
        F.when(F.col("event_type") == "A03_DISCHARGE", 3)
        .when(F.col("event_type") == "A02_TRANSFER", 2)
        .otherwise(1)
    )
    location_window = Window.partitionBy("patient_id", "encounter_id").orderBy(
        F.col("event_ts").desc(), event_priority.desc(), F.col("event_id").desc(),
        F.col("_ingest_ts"), F.col("_source_file"),
    )
    identity_window = Window.partitionBy("event_id").orderBy(
        "_ingest_ts", "_source_file", "event_ts", "patient_id", "encounter_id",
        "event_type", "department", "bed_id",
    )
    return (
        spark.read.table(BRONZE_ADT_SOURCE)
        .where(OPERATIONAL_EVENT_TIME)
        .where(OPERATIONAL_EVENT_KEYS)
        .where(F.col("event_type").isin("A01_ADMIT", "A02_TRANSFER", "A03_DISCHARGE"))
        .withColumn("_identity_rank", F.row_number().over(identity_window))
        .where(F.col("_identity_rank") == 1)
        .withColumn("_rn", F.row_number().over(location_window))
        .where("_rn = 1")
        .select(
            F.col("patient_id").alias("location_patient_id"),
            F.col("encounter_id").alias("location_encounter_id"),
            F.col("department").alias("current_department"),
            F.col("bed_id").alias("current_bed_id"),
            F.col("event_type").alias("current_adt_event"),
            F.col("event_ts").alias("location_event_ts"),
        )
    )


# ---------------------------------------------------------------------------
# Patient 360 — latest triage, vitals, complaints, and location per patient
# ---------------------------------------------------------------------------

# CF360-005: Liquid clustering table properties for Free Edition performance
_GOLD_TABLE_PROPS = {
    "delta.feature.allowColumnDefaults": "supported",
    "delta.clusteringKeys": "patient_id,encounter_id",
}

@dp.materialized_view(name="gold_patient_360", comment="Latest operational Patient 360 assembled from triage, vitals, complaints and reconciled ADT events.", table_properties=_GOLD_TABLE_PROPS)
def gold_patient_360():
    triage = latest_per_patient(
        "silver_triage",
        [
            "patient_id", "encounter_id", F.col("event_ts").alias("triage_ts"), "age", "sex",
            "arrival_mode", "triage_acuity", "pain_score", "num_prior_visits", "shock_index",
        ],
    )
    current_encounters = triage.select("patient_id", "encounter_id")
    vitals = latest_per_patient(
        "silver_vitals",
        [
            "patient_id", "encounter_id", F.col("event_ts").alias("latest_vital_ts"),
            F.col("heart_rate").alias("latest_heart_rate"),
            F.col("spo2").alias("latest_spo2"),
            F.col("systolic_bp").alias("latest_systolic_bp"),
            F.col("diastolic_bp").alias("latest_diastolic_bp"),
            F.col("temperature_c").alias("latest_temperature_c"),
            F.col("operational_alert_flag").alias("latest_operational_alert_flag"),
        ],
        partition_cols=("patient_id", "encounter_id"),
        eligible_keys=current_encounters,
    )
    complaints = latest_per_patient(
        "silver_chief_complaints",
        ["patient_id", "encounter_id", "chief_complaint_clean"],
        partition_cols=("patient_id", "encounter_id"),
        eligible_keys=current_encounters,
    )
    location = reconcile_latest_adt()
    return (
        triage
        .join(vitals, ["patient_id", "encounter_id"], "left")
        .join(complaints, ["patient_id", "encounter_id"], "left")
        .join(
            location,
            (F.col("patient_id") == F.col("location_patient_id"))
            & (F.col("encounter_id") == F.col("location_encounter_id")),
            "left",
        )
        .drop("location_patient_id")
        .withColumn(
            "is_currently_admitted",
            F.coalesce(
                (F.col("current_adt_event") != F.lit("A03_DISCHARGE"))
                # Match the generator's bed reservation window for synthetic encounters.
                & (F.col("location_event_ts") >= F.expr("current_timestamp() - INTERVAL 48 HOURS")),
                F.lit(False),
            ),
        )
    )


# ---------------------------------------------------------------------------
# Hospital Command Center — single-row KPI snapshot for dashboards
# ---------------------------------------------------------------------------

@dp.materialized_view(name="gold_hospital_command_center", comment="Single-row hospital operations KPI snapshot for AI/BI dashboards.", table_properties=_GOLD_TABLE_PROPS)
def gold_hospital_command_center():
    p = spark.read.table("gold_patient_360")
    return p.agg(
        F.sum(F.col("is_currently_admitted").cast("int")).alias("active_patients"),
        F.sum(((F.col("current_department") == "Emergency") & F.col("is_currently_admitted")).cast("int")).alias("ed_patients"),
        F.sum(((F.col("current_department") == "ICU") & F.col("is_currently_admitted")).cast("int")).alias("icu_patients"),
        F.sum((F.col("latest_operational_alert_flag") & F.col("is_currently_admitted")).cast("int")).alias("operational_alert_patients"),
        F.avg(F.when(F.col("is_currently_admitted"), F.col("triage_acuity"))).alias("avg_triage_acuity_active"),
    ).withColumn("snapshot_ts", F.current_timestamp())


# ---------------------------------------------------------------------------
# Department Hourly — ADT event counts by department for patient-flow analytics
# ---------------------------------------------------------------------------

@dp.materialized_view(name="gold_department_hourly", comment="Hourly ADT event counts by department for patient-flow analytics.", table_properties=_GOLD_TABLE_PROPS)
def gold_department_hourly():
    a = spark.read.table("silver_adt").where(OPERATIONAL_EVENT_TIME).where(OPERATIONAL_EVENT_KEYS)
    return (
        a.withColumn("event_hour", F.date_trunc("hour", "event_ts"))
        .groupBy("event_hour", "department", "event_type")
        .agg(F.count("*").alias("event_count"), F.countDistinct("patient_id").alias("patient_count"))
    )


# ---------------------------------------------------------------------------
# Live Alerts — patients with active operational vital threshold alerts
# Note: These are synthetic operational thresholds, NOT clinical alerts.
# ---------------------------------------------------------------------------

@dp.materialized_view(name="gold_live_alerts", comment="Latest synthetic operational vital threshold alerts; not clinical alerts.", table_properties=_GOLD_TABLE_PROPS)
def gold_live_alerts():
    # Only current-encounter alerts for actively admitted patients; a previous
    # discharged encounter must not appear as a new "live" alert.
    admitted = (
        spark.read.table("gold_patient_360")
        .where(F.col("is_currently_admitted"))
        .select("patient_id", "encounter_id")
    )
    latest = latest_per_patient(
        "silver_vitals", partition_cols=("patient_id", "encounter_id"),
        eligible_keys=admitted,
    )
    return (
        latest.join(admitted, ["patient_id", "encounter_id"], "inner")
        .where(F.col("operational_alert_flag") == True)
        .select(
            "patient_id", "encounter_id", "event_ts", "heart_rate", "spo2", "systolic_bp",
            "diastolic_bp", "temperature_c", "respiratory_rate", "fall_detected",
            "operational_alert_flag", "source",
        )
    )


# ---------------------------------------------------------------------------
# Triage Training — curated feature table for ML model training
# ---------------------------------------------------------------------------

@dp.materialized_view(name="gold_triage_training", comment="Curated feature table for the portfolio ED triage ML experiment.", table_properties=_GOLD_TABLE_PROPS)
def gold_triage_training():
    t = spark.read.table("silver_triage").where(PLAUSIBLE_EVENT_TIME)
    return t.select(
        "patient_id", "encounter_id", "arrival_mode", "arrival_hour", "arrival_day", "age", "sex",
        "systolic_bp", "diastolic_bp", "heart_rate", "respiratory_rate", "temperature_c", "spo2",
        "gcs_total", "pain_score", "num_prior_visits", "shock_index", "triage_acuity", "source",
    ).where(F.col("triage_acuity").isNotNull())
