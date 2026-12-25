# Databricks notebook source
"""
CareFlow360 — Create Presentation Views
=======================================

Creates views in the bronze, silver, and gold presentation schemas that
point to the SDP pipeline tables in the pipeline working schema.

This notebook runs as a job task after the pipeline refresh completes.

Parameters (via widgets):
  catalog:          Unity Catalog catalog name (e.g., workspace)
  pipeline_schema:  SDP pipeline working schema (e.g., careflow360)
  bronze_schema:    Bronze presentation schema (e.g., careflow360_bronze)
  silver_schema:    Silver presentation schema (e.g., careflow360_silver)
  gold_schema:      Gold presentation schema (e.g., careflow360_gold)
"""

import re
import json
from datetime import datetime, timezone

# Read widget parameters
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("pipeline_schema", "careflow360")
dbutils.widgets.text("bronze_schema", "careflow360_bronze")
dbutils.widgets.text("silver_schema", "careflow360_silver")
dbutils.widgets.text("gold_schema", "careflow360_gold")
dbutils.widgets.text("bounded_state_contract", "")
dbutils.widgets.text("bounded_job_run_id", "")

CATALOG = dbutils.widgets.get("catalog")
PIPELINE_SCHEMA = dbutils.widgets.get("pipeline_schema")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema")
BOUNDED_STATE_CONTRACT = dbutils.widgets.get("bounded_state_contract")

# Validate identifiers before interpolating them into DDL.
for value in [CATALOG, PIPELINE_SCHEMA, BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Unsafe Unity Catalog identifier: {value!r}")

# This branch is inactive in every bundled target. A separately approved
# lifecycle patch first switches the existing views and persists this binding.
# It preserves the task role: candidate refresh precedes normal category and
# forecast work, while the legacy task continues only the four Bronze flows.
def load_bounded_runtime(contract, root):
    """Compile pinned bytes freshly; do not trust imported helpers or pyc caches."""
    import hashlib
    import sys
    import types
    expected = {item["path"]: item["sha256"] for item in contract["reviewed_source_sha256"]}
    for name in ("verify_bounded_state_candidate", "prepare_bounded_state_cutover", "bounded_state_lifecycle"):
        relative = f"scripts/{name}.py"
        path = root / relative
        source = path.read_bytes()
        if hashlib.sha256(source).hexdigest() != expected.get(relative):
            raise ValueError("Lifecycle helper differs from the approved exact source")
        module = types.ModuleType(name)
        module.__file__ = str(path)
        # Load in dependency order. Compile the verified bytes directly instead
        # of allowing the import system to reuse a previously loaded module/pyc.
        sys.modules[name] = module
        exec(compile(source, str(path), "exec"), module.__dict__)
    return module


if BOUNDED_STATE_CONTRACT:
    import hashlib
    from pathlib import Path
    from databricks.sdk import WorkspaceClient

    if len(BOUNDED_STATE_CONTRACT.encode("utf-8")) > 65536:
        raise ValueError("Bounded-state contract is too large")
    def unique_contract_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate bounded-state contract key")
            result[key] = value
        return result
    contract = json.loads(BOUNDED_STATE_CONTRACT, object_pairs_hook=unique_contract_pairs)
    runtime_path = Path.cwd().parents[1] / "scripts/bounded_state_lifecycle.py"
    if (not isinstance(contract, dict) or not runtime_path.is_file()
            or hashlib.sha256(runtime_path.read_bytes()).hexdigest() != contract.get("runtime_module_sha256")):
        raise ValueError("Reviewed lifecycle runtime is unavailable in the deployed workspace files")
    runtime = load_bounded_runtime(contract, runtime_path.parents[1])
    runtime.validate_contract(contract)
    if (contract["catalog"], contract["legacy_schema"], contract["silver_schema"], contract["gold_schema"]) != (
            CATALOG, PIPELINE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA):
        raise ValueError("Bounded lifecycle binding differs from the notebook routing")
    def record_cycle(stage, data):
        print(json.dumps({"bounded_state_stage": stage, "evidence": data}, sort_keys=True, allow_nan=False))
    runtime.refresh_candidate(runtime.sdk_cli(WorkspaceClient()),
                              lambda statement: [list(row) for row in spark.sql(statement).collect()],
                              contract, record_cycle, job_run_id=dbutils.widgets.get("bounded_job_run_id"))

# Ensure presentation schemas exist
for schema, comment in [
    (BRONZE_SCHEMA, "Bronze layer: raw ingested hospital events. Access restricted to data engineering."),
    (SILVER_SCHEMA, "Silver layer: cleansed, deduplicated, enriched hospital events. Access for analysts and ML engineers."),
    (GOLD_SCHEMA, "Gold layer: analytics-ready aggregates, ML features, and policy docs. Access for all consumers."),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")
    print(f"✓ Schema: {CATALOG}.{schema}")

# Explicit reviewed presentation columns. Add new columns deliberately rather
# than silently exposing every field introduced to a producer.
PRESENTATION_COLUMNS = {
    "bronze_triage": (
        "event_id", "patient_id", "encounter_id", "event_ts", "arrival_mode", "arrival_hour", "arrival_day", "age", "sex", "systolic_bp", "diastolic_bp", "heart_rate", "respiratory_rate", "temperature_c", "spo2", "gcs_total", "pain_score", "num_prior_visits", "triage_acuity", "source", "_ingest_ts", "_source_file"
    ),
    "bronze_vitals": (
        "event_id", "patient_id", "encounter_id", "event_ts", "heart_rate", "spo2", "systolic_bp", "diastolic_bp", "temperature_c", "respiratory_rate", "fall_detected", "source", "_ingest_ts", "_source_file"
    ),
    "bronze_adt": (
        "event_id", "patient_id", "encounter_id", "event_ts", "event_type", "department", "bed_id", "operation", "source", "_ingest_ts", "_source_file"
    ),
    "bronze_chief_complaints": (
        "event_id", "patient_id", "encounter_id", "event_ts", "chief_complaint_raw", "source", "_ingest_ts", "_source_file"
    ),
    "silver_triage": (
        "event_id", "patient_id", "encounter_id", "event_ts", "arrival_mode", "arrival_hour", "arrival_day", "age", "sex", "systolic_bp", "diastolic_bp", "heart_rate", "respiratory_rate", "temperature_c", "spo2", "gcs_total", "pain_score", "num_prior_visits", "triage_acuity", "source", "_ingest_ts", "_source_file", "shock_index", "pulse_pressure", "arrival_date", "arrival_hour_event", "data_quality_status"
    ),
    "silver_triage_quarantine": (
        "event_id", "patient_id", "encounter_id", "event_ts", "arrival_mode", "arrival_hour", "arrival_day", "age", "sex", "systolic_bp", "diastolic_bp", "heart_rate", "respiratory_rate", "temperature_c", "spo2", "gcs_total", "pain_score", "num_prior_visits", "triage_acuity", "source", "_ingest_ts", "_source_file", "rejection_reason"
    ),
    "silver_event_rejections": (
        "event_stream", "event_id", "patient_id", "encounter_id", "event_ts", "_ingest_ts", "_source_file", "rejection_reasons"
    ),
    "silver_vitals": (
        "event_id", "patient_id", "encounter_id", "event_ts", "heart_rate", "spo2", "systolic_bp", "diastolic_bp", "temperature_c", "respiratory_rate", "fall_detected", "source", "_ingest_ts", "_source_file", "operational_alert_flag", "vital_date"
    ),
    "silver_adt": (
        "event_id", "patient_id", "encounter_id", "event_ts", "event_type", "department", "bed_id", "operation", "source", "_ingest_ts", "_source_file", "event_date"
    ),
    "silver_chief_complaints": (
        "event_id", "patient_id", "encounter_id", "event_ts", "chief_complaint_raw", "source", "_ingest_ts", "_source_file", "chief_complaint_clean"
    ),
    "gold_patient_360": (
        "patient_id", "encounter_id", "triage_ts", "age", "sex", "arrival_mode", "triage_acuity", "pain_score", "num_prior_visits", "shock_index", "latest_vital_ts", "latest_heart_rate", "latest_spo2", "latest_systolic_bp", "latest_diastolic_bp", "latest_temperature_c", "latest_operational_alert_flag", "chief_complaint_clean", "location_encounter_id", "current_department", "current_bed_id", "current_adt_event", "location_event_ts", "is_currently_admitted"
    ),
    "gold_hospital_command_center": (
        "active_patients", "ed_patients", "icu_patients", "operational_alert_patients", "avg_triage_acuity_active", "snapshot_ts"
    ),
    "gold_department_hourly": (
        "event_hour", "department", "event_type", "event_count", "patient_count"
    ),
    "gold_live_alerts": (
        "patient_id", "encounter_id", "event_ts", "heart_rate", "spo2", "systolic_bp", "diastolic_bp", "temperature_c", "respiratory_rate", "fall_detected", "operational_alert_flag", "source"
    ),
    "gold_triage_training": (
        "patient_id", "encounter_id", "arrival_mode", "arrival_hour", "arrival_day", "age", "sex", "systolic_bp", "diastolic_bp", "heart_rate", "respiratory_rate", "temperature_c", "spo2", "gcs_total", "pain_score", "num_prior_visits", "shock_index", "triage_acuity", "source"
    ),
}


def projection(table):
    return ", ".join(PRESENTATION_COLUMNS[table])


# Bronze views
bronze_tables = ["bronze_triage", "bronze_vitals", "bronze_adt", "bronze_chief_complaints"]
for t in bronze_tables:
    view_name = t.replace("bronze_", "")
    spark.sql(
        f"CREATE OR REPLACE VIEW {CATALOG}.{BRONZE_SCHEMA}.{view_name} "
        f"COMMENT 'Bronze view -> {CATALOG}.{PIPELINE_SCHEMA}.{t}' "
        f"AS SELECT {projection(t)} FROM {CATALOG}.{PIPELINE_SCHEMA}.{t}"
    )
    print(f"  ✓ {BRONZE_SCHEMA}.{view_name}")

def deterministic_location_history_sql(source_table):
    """Read ordered intervals while retaining the legacy timestamp column contract."""
    return f"""
        SELECT event_id, patient_id, encounter_id, event_ts, event_type, department, bed_id, source,
               event_ts AS __START_AT,
               lead(event_ts) OVER (
                   PARTITION BY patient_id, encounter_id
                   ORDER BY event_ts,
                            CASE event_type WHEN 'A01_ADMIT' THEN 1
                                            WHEN 'A02_TRANSFER' THEN 2
                                            WHEN 'A03_DISCHARGE' THEN 3 END,
                            event_id
               ) AS __END_AT
        FROM {source_table}
        WHERE event_type IN ('A01_ADMIT', 'A02_TRANSFER', 'A03_DISCHARGE')
          AND event_ts IS NOT NULL AND _ingest_ts IS NOT NULL
          AND event_ts <= _ingest_ts + INTERVAL 5 MINUTES
    """


# Silver views
silver_tables = ["silver_triage", "silver_triage_quarantine", "silver_event_rejections", "silver_vitals", "silver_adt", "silver_chief_complaints", "silver_patient_location_history"]
for t in silver_tables:
    if BOUNDED_STATE_CONTRACT:
        # Exact routes/identities/owners/grants were checked before and after
        # candidate refresh. Do not recreate them or restore legacy routing.
        continue
    view_name = t.replace("silver_", "")
    destination = f"{CATALOG}.{SILVER_SCHEMA}.{view_name}"
    if t == "silver_patient_location_history":
        # Keep the existing presentation view identity and grants. The managed
        # timestamp-only SCD2 table and its checkpoint remain untouched.
        action = "ALTER VIEW" if spark.catalog.tableExists(destination) else "CREATE VIEW"
        history = deterministic_location_history_sql(f"{CATALOG}.{PIPELINE_SCHEMA}.silver_adt")
        spark.sql(f"{action} {destination} AS {history}")
    else:
        spark.sql(
            f"CREATE OR REPLACE VIEW {destination} "
            f"COMMENT 'Silver view -> {CATALOG}.{PIPELINE_SCHEMA}.{t}' "
            f"AS SELECT {projection(t)} FROM {CATALOG}.{PIPELINE_SCHEMA}.{t}"
        )
    print(f"  ✓ {SILVER_SCHEMA}.{view_name}")

# Gold views (pipeline tables only; predictions and policy_chunks are physical tables)
gold_tables = ["gold_patient_360", "gold_hospital_command_center", "gold_department_hourly", "gold_live_alerts", "gold_triage_training"]
for t in gold_tables:
    if BOUNDED_STATE_CONTRACT:
        continue
    view_name = t.replace("gold_", "")
    spark.sql(
        f"CREATE OR REPLACE VIEW {CATALOG}.{GOLD_SCHEMA}.{view_name} "
        f"COMMENT 'Gold view -> {CATALOG}.{PIPELINE_SCHEMA}.{t}' "
        f"AS SELECT {projection(t)} FROM {CATALOG}.{PIPELINE_SCHEMA}.{t}"
    )
    print(f"  ✓ {GOLD_SCHEMA}.{view_name}")

# ---------------------------------------------------------------------------
# Gold analytics views on top of notebook-produced physical tables.
# The CareFlow360 Hospital Operations Dashboard depends on these.
# ---------------------------------------------------------------------------

# 1) Model quality + current-encounter prediction views.
#    Pure SQL over physical tables: no AI-function quota cost per run.
#    Prediction-dependent views are CONDITIONAL: on a fresh install this
#    task runs before the first ML training write, so triage_predictions
#    does not exist yet and creating these views would fail the whole task.
#    The model task creates these views after its first successful prediction write.
predictions_table = f"{CATALOG}.{GOLD_SCHEMA}.triage_predictions"
if spark.catalog.tableExists(predictions_table):
    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {CATALOG}.{GOLD_SCHEMA}.triage_model_quality
        COMMENT 'Synthetic intake agreement on unique encounter pairs, including training encounters.'
    AS WITH predictions AS (
      SELECT patient_id, encounter_id, max(predicted_triage_acuity) AS predicted_triage_acuity
      FROM {CATALOG}.{GOLD_SCHEMA}.triage_predictions WHERE patient_id = trim(patient_id) AND length(patient_id) > 0
        AND encounter_id = trim(encounter_id) AND length(encounter_id) > 0
      GROUP BY patient_id, encounter_id
      HAVING count(predicted_triage_acuity) = count(*) AND count(*) = 1
         AND max(predicted_triage_acuity) IN (1,2,3,4,5)
    ), labels AS (
      SELECT patient_id, encounter_id, max(triage_acuity) AS triage_acuity
      FROM {CATALOG}.{GOLD_SCHEMA}.triage_training WHERE patient_id = trim(patient_id) AND length(patient_id) > 0
        AND encounter_id = trim(encounter_id) AND length(encounter_id) > 0
      GROUP BY patient_id, encounter_id
      HAVING count(triage_acuity) = count(*) AND count(*) = 1
         AND max(triage_acuity) IN (1,2,3,4,5)
    )
    SELECT p.patient_id, p.predicted_triage_acuity, t.triage_acuity AS actual_triage_acuity,
           CAST(p.predicted_triage_acuity = t.triage_acuity AS INT) AS correct, p.encounter_id
    FROM predictions p JOIN labels t
      ON p.patient_id = t.patient_id AND p.encounter_id = t.encounter_id
        """
    )
    print(f"  ✓ {GOLD_SCHEMA}.triage_model_quality")

    # 1b) Current-encounter prediction view. triage_predictions is
    #     append-only per (patient_id, encounter_id), so a returning
    #     patient keeps predictions for earlier encounters. This view
    #     keeps only predictions matching the patient's current encounter
    #     in Patient 360; triage_model_quality above remains the historical
    #     (all-encounter, in-sample) agreement view.
    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {CATALOG}.{GOLD_SCHEMA}.triage_predictions_current
        COMMENT 'Predictions matching each patient current encounter in Patient 360; obsolete outcomes from earlier encounters are excluded. Historical agreement: see triage_model_quality.'
        AS WITH verified_predictions AS (
      SELECT patient_id, encounter_id, max(predicted_triage_acuity) AS predicted_triage_acuity
      FROM {CATALOG}.{GOLD_SCHEMA}.triage_predictions
      WHERE patient_id = trim(patient_id) AND length(patient_id) > 0
        AND encounter_id = trim(encounter_id) AND length(encounter_id) > 0
      GROUP BY patient_id, encounter_id
      HAVING count(*) = 1 AND max(predicted_triage_acuity) IN (1,2,3,4,5)
    ), verified_patients AS (
      SELECT trim(patient_id) AS patient_id, max(encounter_id) AS encounter_id, max(triage_acuity) AS triage_acuity
      FROM {CATALOG}.{GOLD_SCHEMA}.patient_360
      WHERE length(trim(patient_id)) > 0
      GROUP BY trim(patient_id)
      HAVING count(*) = 1 AND max(triage_acuity) IN (1,2,3,4,5)
        AND max(patient_id) = trim(max(patient_id))
        AND max(encounter_id) = trim(max(encounter_id)) AND length(max(encounter_id)) > 0
    )
    SELECT p.patient_id, p.encounter_id, p.predicted_triage_acuity,
           t.triage_acuity AS actual_triage_acuity,
           CAST(p.predicted_triage_acuity = t.triage_acuity AS INT) AS correct
    FROM verified_predictions p JOIN verified_patients t
      ON p.patient_id = t.patient_id AND p.encounter_id = t.encounter_id
    """
    )
    print(f"  ✓ {GOLD_SCHEMA}.triage_predictions_current")
else:
    print(
        f"  - {GOLD_SCHEMA}.triage_model_quality and triage_predictions_current "
        f"deferred: {predictions_table} does not exist yet (fresh install). "
        f"The model task creates them after its first successful prediction write."
    )

# Keep the dashboard table available even when the optional model endpoint
# is inaccessible. Preserve earlier classifications and label new inputs.
categories_table = f"{CATALOG}.{GOLD_SCHEMA}.chief_complaint_categories"
if not spark.catalog.tableExists(categories_table):
    spark.sql(f"CREATE TABLE {categories_table} (chief_complaint_clean STRING, clinical_category STRING) USING DELTA")
spark.sql(f"""
MERGE INTO {categories_table} t USING (
  SELECT DISTINCT chief_complaint_clean FROM {CATALOG}.{SILVER_SCHEMA}.chief_complaints
  WHERE chief_complaint_clean IS NOT NULL AND length(trim(chief_complaint_clean)) > 0
    AND chief_complaint_clean = trim(chief_complaint_clean)
) s ON t.chief_complaint_clean=s.chief_complaint_clean
WHEN NOT MATCHED THEN INSERT (chief_complaint_clean,clinical_category)
VALUES (s.chief_complaint_clean,'unclassified')
""")

print("\nAll presentation views created successfully!")

# The census uses only synthetic beds in the generator's department pools.
# A persistence forecast repeats the latest observed census for the next day.
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{GOLD_SCHEMA}.department_capacity_forecast AS
WITH capacities(department, capacity) AS (
  VALUES ('Emergency',80),('Observation',60),('Medical',60),('Surgical',60),('ICU',40),('Telemetry',40)
), census AS (
  SELECT current_department AS department, count(*) AS admitted,
         count(DISTINCT current_bed_id) AS occupied_beds
  FROM {CATALOG}.{GOLD_SCHEMA}.patient_360 WHERE is_currently_admitted
  GROUP BY current_department
)
SELECT c.department, c.capacity, coalesce(s.admitted,0) AS admitted,
       coalesce(s.occupied_beds,0) AS occupied_beds,
       c.capacity - coalesce(s.occupied_beds,0) AS available_beds,
       date_add(CAST(convert_timezone(current_timezone(), 'UTC', current_timestamp()) AS DATE), 1) AS forecast_date,
       coalesce(s.occupied_beds,0) AS forecast_occupied_beds
FROM capacities c LEFT JOIN census s ON c.department=s.department
""")
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{GOLD_SCHEMA}.encounter_journeys AS
WITH ranked_events AS (
  SELECT patient_id, encounter_id, event_id, event_ts, department, event_type, ROW_NUMBER() OVER (
    PARTITION BY patient_id, encounter_id ORDER BY event_ts DESC, event_id DESC
  ) AS journey_rank
  FROM {CATALOG}.{SILVER_SCHEMA}.adt
), events AS (
  SELECT patient_id, encounter_id,
         min(CASE WHEN event_type='A01_ADMIT' THEN event_ts END) AS admitted_at,
         max(CASE WHEN event_type='A03_DISCHARGE' THEN event_ts END) AS discharged_at,
         count_if(event_type='A02_TRANSFER') AS transfers,
         sort_array(collect_list(CASE WHEN journey_rank <= 100 THEN
           named_struct('event_ts',event_ts,'event_id',event_id,
                        'department',department,'event_type',event_type) END)) AS journey,
         count(*) AS journey_event_count, count(*) > 100 AS journey_truncated
  FROM ranked_events GROUP BY patient_id,encounter_id
)
SELECT patient_id, encounter_id, admitted_at, discharged_at, transfers, journey,
       journey_event_count, journey_truncated, CASE WHEN discharged_at >= admitted_at
               THEN timestampdiff(MINUTE,admitted_at,discharged_at)/60.0 END AS completed_stay_hours
FROM events
""")

# Freeze the first observed post-refresh census each UTC day. A retry cannot
# revise yesterday's observation or a forecast after its target is known.
capture_time = datetime.now(timezone.utc)
capture_day = capture_time.date().isoformat()
observed = f"{CATALOG}.{GOLD_SCHEMA}.department_daily_occupancy"
forecasts = f"{CATALOG}.{GOLD_SCHEMA}.department_occupancy_forecast_history"
errors = f"{CATALOG}.{GOLD_SCHEMA}.department_occupancy_errors"
spark.sql(f"""CREATE TABLE IF NOT EXISTS {observed} (
 snapshot_day DATE, observed_at TIMESTAMP, department STRING, occupied_beds BIGINT, capacity BIGINT
) USING DELTA""")
spark.sql(f"""MERGE INTO {observed} t USING (
 SELECT DATE '{capture_day}' AS snapshot_day, TIMESTAMP '{capture_time.isoformat()}' AS observed_at, department,
        occupied_beds,cast(capacity as bigint) AS capacity FROM {CATALOG}.{GOLD_SCHEMA}.department_capacity_forecast
 WHERE CAST(convert_timezone(current_timezone(), 'UTC', current_timestamp()) AS DATE) = DATE '{capture_day}'
) s ON t.department=s.department AND t.snapshot_day=s.snapshot_day
WHEN NOT MATCHED THEN INSERT *""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {forecasts} (
 origin_day DATE,target_day DATE,department STRING,method STRING,forecast_beds DOUBLE
) USING DELTA""")
spark.sql(f"""MERGE INTO {forecasts} t USING (
 WITH daily AS (
   SELECT department, snapshot_day, max(occupied_beds) AS occupied_beds
   FROM {observed}
   WHERE snapshot_day BETWEEN date_sub(DATE '{capture_day}', 6) AND DATE '{capture_day}'
   GROUP BY department, snapshot_day
   HAVING count(*) = 1 AND max(capacity) > 0 AND max(occupied_beds) BETWEEN 0 AND max(capacity)
     AND CAST(convert_timezone(current_timezone(), 'UTC', max(observed_at)) AS DATE) = snapshot_day
     AND max(observed_at) <= CURRENT_TIMESTAMP()
 ), captured AS (
   SELECT a.snapshot_day AS origin_day, date_add(a.snapshot_day,1) AS target_day, a.department,
          a.occupied_beds, CASE WHEN count(h.snapshot_day)=3 THEN avg(h.occupied_beds) END AS trailing,
          max(prior.occupied_beds) AS weekday
   FROM daily a LEFT JOIN daily h ON a.department=h.department
     AND h.snapshot_day BETWEEN date_sub(a.snapshot_day,2) AND a.snapshot_day
   LEFT JOIN daily prior ON a.department=prior.department AND prior.snapshot_day=date_sub(a.snapshot_day,6)
   WHERE a.snapshot_day=DATE '{capture_day}'
     AND CAST(convert_timezone(current_timezone(), 'UTC', current_timestamp()) AS DATE) = a.snapshot_day
   GROUP BY a.snapshot_day, a.department, a.occupied_beds)
 SELECT origin_day,target_day,department,method,forecast_beds FROM captured
 LATERAL VIEW stack(3,'persistence',double(occupied_beds),'trailing_three_days',double(trailing),
  'same_weekday',double(weekday)) z AS method,forecast_beds WHERE forecast_beds IS NOT NULL
) s ON t.origin_day=s.origin_day AND t.department=s.department AND t.method=s.method
WHEN NOT MATCHED THEN INSERT *""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {errors} (
 origin_day DATE,target_day DATE,department STRING,method STRING,forecast_beds DOUBLE,
 actual_beds BIGINT,capacity BIGINT,absolute_error DOUBLE,high_occupancy BOOLEAN
) USING DELTA""")
spark.sql(f"""MERGE INTO {errors} t USING (
 WITH actual AS (
   SELECT department, snapshot_day, max(occupied_beds) AS occupied_beds, max(capacity) AS capacity
   FROM {observed}
   WHERE snapshot_day <= CAST(convert_timezone(current_timezone(), 'UTC', current_timestamp()) AS DATE)
   GROUP BY department, snapshot_day
   HAVING count(*) = 1 AND max(capacity) > 0 AND max(occupied_beds) BETWEEN 0 AND max(capacity)
     AND CAST(convert_timezone(current_timezone(), 'UTC', max(observed_at)) AS DATE) = snapshot_day
     AND max(observed_at) <= CURRENT_TIMESTAMP()
 ), issued AS (
   SELECT origin_day, department, method, max(target_day) AS target_day, max(forecast_beds) AS forecast_beds
   FROM {forecasts}
   WHERE method IN ('persistence', 'trailing_three_days', 'same_weekday')
   GROUP BY origin_day, department, method
   HAVING count(*) = 1 AND max(target_day) = date_add(origin_day, 1)
 )
 SELECT f.origin_day,f.target_day,f.department,f.method,f.forecast_beds,a.occupied_beds AS actual_beds,a.capacity,abs(f.forecast_beds-a.occupied_beds) AS absolute_error,
   try_divide(a.occupied_beds,a.capacity)>=0.8 AS high_occupancy
 FROM issued f JOIN actual a ON a.department=f.department AND a.snapshot_day=f.target_day
 WHERE f.forecast_beds BETWEEN 0 AND a.capacity
) s ON t.origin_day=s.origin_day AND t.department=s.department AND t.method=s.method
WHEN NOT MATCHED THEN INSERT *""")
