# Databricks notebook source
# MAGIC %md
# MAGIC # 10 — Maintenance: OPTIMIZE and VACUUM owned Delta tables
# MAGIC **Cell 1:** OPTIMIZE then VACUUM (RETAIN 168 HOURS = 7 days) every owned
# MAGIC Delta-backed table. Databricks VACUUM only accepts a HOURS interval and
# MAGIC rejects a DAYS interval with a parse syntax error, so never write a DAYS interval here. This is a housekeeping task only: it compacts
# MAGIC small files and removes files older than the retention window. It does
# MAGIC not change any row, schema, or quality result, and it never touches any
# MAGIC other project's tables.
# MAGIC
# MAGIC Tables covered (12): the 9 streaming tables in the SDP pipeline working
# MAGIC schema — 4 bronze, 4 silver, 1 SCD2 location history — plus the 3
# MAGIC physical Delta tables in the gold presentation schema
# MAGIC (`triage_predictions`, `policy_chunks`, `chief_complaint_categories`).
# MAGIC Materialized views (the 5 gold_* views and `silver_triage_quarantine`)
# MAGIC are recomputed by the pipeline refresh and are pipeline-managed, so
# MAGIC they are NOT maintained here; presentation views have no files to
# MAGIC compact. Databricks predictive optimization also manages
# MAGIC OPTIMIZE/VACUUM for Unity Catalog pipeline tables automatically; this
# MAGIC explicit pass is the auditable step that runs even where predictive
# MAGIC optimization has not (yet) run. The daily pipeline refresh runs inside
# MAGIC the 168-hour retention window, so a streaming read never falls behind
# MAGIC the vacuumed files.

# COMMAND ----------

# DBTITLE 1,Pin UTC session timezone and validate identifiers
import re

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("pipeline_schema", "careflow360")
dbutils.widgets.text("gold_schema", "careflow360_gold")
catalog = dbutils.widgets.get("catalog").strip()
pipeline_schema = dbutils.widgets.get("pipeline_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
for value in (catalog, pipeline_schema, gold_schema):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Unsafe Unity Catalog identifier: {value!r}")
PIPELINE = f"{catalog}.{pipeline_schema}"
GOLD = f"{catalog}.{gold_schema}"
# Pin UTC so maintenance timestamps are reproducible across environments.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Cell 1 (continued): the full owned-table list, in Bronze -> Silver -> Gold
# order. Ops/quality logs do not exist for CareFlow360; quality is enforced
# in-pipeline and in notebook 06, so there is no ops table to maintain here.
TABLES = [
    f"{PIPELINE}.bronze_triage",
    f"{PIPELINE}.bronze_vitals",
    f"{PIPELINE}.bronze_adt",
    f"{PIPELINE}.bronze_chief_complaints",
    f"{PIPELINE}.silver_triage",
    f"{PIPELINE}.silver_vitals",
    f"{PIPELINE}.silver_adt",
    f"{PIPELINE}.silver_chief_complaints",
    f"{PIPELINE}.silver_patient_location_history",
    f"{GOLD}.triage_predictions",
    f"{GOLD}.policy_chunks",
    f"{GOLD}.chief_complaint_categories",
]

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 2:** For each table that exists, run OPTIMIZE, then VACUUM RETAIN
# MAGIC 168 HOURS, optionally reporting exact row counts. A missing table is skipped and reported, not
# MAGIC silently treated as maintained. No .cache()/.persist() calls: Databricks
# MAGIC serverless rejects them.

# COMMAND ----------

dbutils.widgets.dropdown("report_row_counts", "false", ["false", "true"], "Report exact row counts")
report_row_counts = dbutils.widgets.get("report_row_counts") == "true"

maintained = []
skipped = []
for table_fqn in TABLES:
    if not spark.catalog.tableExists(table_fqn):
        skipped.append(table_fqn)
        print(f"SKIPPED (missing): {table_fqn}")
        continue
    spark.sql(f"OPTIMIZE {table_fqn}")
    spark.sql(f"VACUUM {table_fqn} RETAIN 168 HOURS")
    maintained.append(table_fqn)
    if report_row_counts:
        row_count = spark.table(table_fqn).count()
        print(f"MAINTAINED: {table_fqn} rows={row_count:,}")
    else:
        print(f"MAINTAINED: {table_fqn}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 3:** Summary only. If any expected table was missing, fail loudly so
# MAGIC the Job run is not mistaken for a complete maintenance pass.

# COMMAND ----------

print(f"Maintenance complete: {len(maintained)}/{len(TABLES)} tables optimized and vacuumed.")
if skipped:
    raise RuntimeError(f"Maintenance incomplete: missing tables: {skipped}")
print("Maintenance complete. No rows, schemas, or quality results changed.")
