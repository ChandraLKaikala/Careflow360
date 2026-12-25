# Databricks notebook source
# MAGIC %md
# MAGIC # CareFlow360 — Free Edition Analytics and Optional AI
# MAGIC Every *executable* cell below uses standard Spark SQL and requires no model-serving endpoint.
# MAGIC The baseline forecast and keyword groups are deterministic demos, **not** AI or clinical predictions.
# MAGIC Optional AI functions can be tried separately where the workspace grants access.
# MAGIC All examples use synthetic data. Do not use this project for clinical care.

# COMMAND ----------

# DBTITLE 1,Configuration and table contracts
import re
from pyspark.sql import functions as F


def widget(name, default):
    try:
        dbutils.widgets.text(name, str(default), name)
    except Exception:
        pass
    try:
        return dbutils.widgets.get(name)
    except Exception:
        return str(default)


catalog = widget("catalog", spark.sql("SELECT current_catalog() AS catalog").first()[0])
gold_schema = widget("gold_schema", "careflow360_gold")
silver_schema = widget("silver_schema", "careflow360_silver")
for value in (catalog, gold_schema, silver_schema):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Unsafe Unity Catalog identifier: {value!r}")

flow_table = f"{catalog}.{gold_schema}.department_hourly"
patient_table = f"{catalog}.{gold_schema}.patient_360"
complaint_table = f"{catalog}.{silver_schema}.chief_complaints"
for name in (flow_table, patient_table, complaint_table):
    if not spark.catalog.tableExists(name):
        raise RuntimeError(f"Required presentation view not found: {name}")

# COMMAND ----------

# DBTITLE 1,Hourly admission volume (historical observations)
def admission_hourly_sql(flow_table):
    return f"""
        WITH flow_keys AS (
          SELECT event_hour, department, event_type, COUNT(*) AS copies,
                 COUNT(event_count) AS count_present, MIN(event_count) AS event_count
          FROM {flow_table}
          WHERE event_hour < date_trunc('HOUR', current_timestamp())
            AND event_hour >= date_trunc('HOUR', current_timestamp()) - INTERVAL 7 DAYS
          GROUP BY event_hour, department, event_type
        )
        SELECT event_hour AS ts,
               CASE WHEN count_if(copies <> 1 OR count_present <> 1 OR event_count <= 0
                  OR event_hour <> date_trunc('HOUR', event_hour)
                  OR department IS NULL OR length(trim(department)) = 0 OR department <> trim(department)
                  OR event_type IS NULL OR event_type NOT IN ('A01_ADMIT', 'A02_TRANSFER', 'A03_DISCHARGE')) = 0
               THEN SUM(CASE WHEN event_type = 'A01_ADMIT' THEN event_count END) END AS admissions
        FROM flow_keys GROUP BY event_hour
    """

# COMMAND ----------

# DBTITLE 1,6-hour moving-average *baseline* forecast (12-hour horizon) (no AI endpoint required)
# This produces a clearly labeled heuristic forecast, not a clinical forecast.
# Anchor on the last closed UTC hour so stale data cannot forecast past hours.
def admissions_forecast_sql(flow_table):
    return f"""
WITH hourly_admissions AS (
  {admission_hourly_sql(flow_table)}
), last_hour AS (
  SELECT date_trunc('HOUR', current_timestamp()) - INTERVAL 1 HOUR AS anchor
), window_hours AS (
  SELECT EXPLODE(SEQUENCE(anchor - INTERVAL 5 HOURS,
                          anchor,
                          INTERVAL 1 HOUR)) AS ts
  FROM last_hour
), baseline AS (
  -- The flow view does not certify complete hourly delivery. A transfer
  -- or discharge row alone cannot establish that zero admissions occurred.
  SELECT CASE WHEN COUNT(o.admissions) = 6
              THEN ROUND(AVG(o.admissions), 2) END AS estimated_admissions_per_hour,
         COUNT(o.admissions) AS observed_hours
  FROM window_hours w
  LEFT JOIN hourly_admissions o ON o.ts = w.ts
), future_hours AS (
  SELECT EXPLODE(SEQUENCE(anchor + INTERVAL 1 HOUR,
                          anchor + INTERVAL 12 HOURS,
                          INTERVAL 1 HOUR)) AS forecast_hour
  FROM last_hour
)
SELECT f.forecast_hour, b.estimated_admissions_per_hour, b.observed_hours,
       CASE WHEN b.observed_hours = 6 THEN 'six_observed_hours' ELSE 'insufficient_observed_hours' END AS coverage_status,
       '6-hour closed UTC moving-average baseline (synthetic demo)' AS method
FROM future_hours f CROSS JOIN baseline b
ORDER BY f.forecast_hour
"""

# Pin the reporting calendar to the same UTC convention as the Gold flow view.
spark.conf.set("spark.sql.session.timeZone", "UTC")
hourly_volume = spark.sql(admission_hourly_sql(flow_table))
display(hourly_volume.orderBy(F.col("ts").desc()).limit(24))
display(spark.sql(admissions_forecast_sql(flow_table)))

# COMMAND ----------

# DBTITLE 1,Aggregate chief complaint keyword categories
# This rule-based text categorization intentionally avoids patient-level output.
def complaint_category_sql(complaint_table):
    return f"""
WITH labeled AS (
  SELECT CASE
    WHEN LOWER(chief_complaint_clean) RLIKE 'chest|palpitation' THEN 'Cardiac-related keyword'
    WHEN LOWER(chief_complaint_clean) RLIKE 'cough|breath' THEN 'Respiratory keyword'
    WHEN LOWER(chief_complaint_clean) RLIKE 'abdominal|vomit|nausea' THEN 'Digestive keyword'
    WHEN LOWER(chief_complaint_clean) RLIKE 'headache|dizz' THEN 'Neurological keyword'
    WHEN LOWER(chief_complaint_clean) RLIKE 'injury|laceration|fall' THEN 'Injury keyword'
    ELSE 'Other keyword' END AS keyword_group
  FROM {complaint_table}
  WHERE chief_complaint_clean IS NOT NULL AND length(trim(chief_complaint_clean)) > 0
)
SELECT keyword_group, COUNT(*) AS complaint_records
FROM labeled
GROUP BY keyword_group
ORDER BY complaint_records DESC
"""

display(spark.sql(complaint_category_sql(complaint_table)))

# COMMAND ----------

# DBTITLE 1,Executive summary from current Patient 360
def executive_kpis_sql(patient_table):
    return f"""
SELECT COUNT(*) AS patient_360_rows,
       count_if(is_currently_admitted) AS active_patients,
       count_if(is_currently_admitted AND current_department='ICU') AS icu_patients,
       ROUND(AVG(CASE WHEN is_currently_admitted AND triage_acuity BETWEEN 1 AND 5
                      THEN triage_acuity END), 2) AS avg_active_triage_acuity
FROM {patient_table}
HAVING COUNT(*) > 0 AND COUNT(*) = COUNT(DISTINCT trim(patient_id))
 AND count_if(patient_id IS NULL OR trim(patient_id) = '' OR patient_id <> trim(patient_id)
              OR is_currently_admitted IS NULL) = 0
"""

display(spark.sql(executive_kpis_sql(patient_table)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional advanced AI features
# MAGIC Databricks SQL `AI_CLASSIFY`, `AI_EXTRACT`, `AI_FORECAST` and `AI_QUERY`
# MAGIC may require workspace-specific feature access or a serving endpoint.
# MAGIC Enable them in a **separate** notebook after confirming availability.
# MAGIC Do not interpret missing permissions as a core pipeline failure.
# MAGIC Keep patient identifiers and row-level synthetic clinical observations out of published outputs.
