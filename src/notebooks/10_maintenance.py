# Databricks notebook source
# MAGIC %md
# MAGIC # 10 — Conditional Delta maintenance
# MAGIC Weekly audit of the 13 owned Delta tables. Check recent Lakeflow
# MAGIC progress before VACUUM, and compact tables with at least 32 files.
# MAGIC The job leaves the task in the DAG and skips maintenance on other days.
# MAGIC Materialized views and presentation views are outside this table set.

# COMMAND ----------

# DBTITLE 1,Pin UTC session timezone and validate identifiers
import re
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("pipeline_schema", "careflow360")
dbutils.widgets.text("gold_schema", "careflow360_gold")
dbutils.widgets.text("landing_volume", "landing")
dbutils.widgets.dropdown("verified_consumer_retention", "false", ["false", "true"])
catalog = dbutils.widgets.get("catalog").strip()
pipeline_schema = dbutils.widgets.get("pipeline_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
landing_volume = dbutils.widgets.get("landing_volume").strip()
consumer_retention_verified = dbutils.widgets.get("verified_consumer_retention") == "true"
for value in (catalog, pipeline_schema, gold_schema, landing_volume):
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
    f"{GOLD}.triage_vital_prediction_history",
    f"{GOLD}.policy_chunks",
    f"{GOLD}.chief_complaint_categories",
]

# COMMAND ----------

def checkpoint_health(pipeline_table):
    flow_names = ", ".join(f"'{name}'" for name in TABLES if name.startswith(f"{PIPELINE}."))
    # Read progress from the pipeline-owned event log. A recent completed update
    # and a prior completed update within retention are required. This is a
    # continuity gate, not a direct read or repair of checkpoint files.
    return spark.sql(f"""
        WITH updates AS (
          SELECT timestamp,
                 origin.update_id AS update_id,
                 get_json_object(details, '$.update_progress.state') AS state,
                 row_number() OVER (PARTITION BY origin.update_id ORDER BY timestamp DESC) AS rank
          FROM event_log(TABLE({pipeline_table}))
          WHERE event_type = 'update_progress'
            AND origin.update_id IS NOT NULL
            AND timestamp >= current_timestamp() - INTERVAL 14 DAYS
        ), latest AS (
          SELECT state, timestamp, update_id
          FROM updates WHERE rank = 1
          ORDER BY timestamp DESC LIMIT 1
        ), boundary AS (
          SELECT latest.state, latest.timestamp, latest.update_id,
                 max(CASE WHEN prior.state = 'COMPLETED' THEN prior.timestamp END) AS prior_success
          FROM latest LEFT JOIN updates prior
            ON prior.rank = 1 AND prior.timestamp < latest.timestamp
          GROUP BY latest.state, latest.timestamp, latest.update_id
        ), flows AS (
          SELECT origin.update_id AS update_id,
                 count(DISTINCT origin.flow_name) FILTER (
                    WHERE get_json_object(details, '$.flow_progress.status') = 'COMPLETED'
                 ) AS completed_flows
          FROM event_log(TABLE({pipeline_table}))
          WHERE event_type = 'flow_progress'
            AND origin.flow_name IN ({flow_names})
            AND timestamp >= current_timestamp() - INTERVAL 36 HOURS
          GROUP BY origin.update_id
        ), recent_errors AS (
          SELECT max(timestamp) AS latest_error
          FROM event_log(TABLE({pipeline_table}))
          WHERE level IN ('ERROR', 'FATAL')
            AND timestamp >= current_timestamp() - INTERVAL 14 DAYS
        )
        SELECT boundary.state,
               timestampdiff(HOUR, boundary.timestamp, current_timestamp()) AS latest_age_hours,
               boundary.prior_success,
               boundary.timestamp AS latest_success,
               coalesce(flows.completed_flows, 0) AS completed_flows,
               recent_errors.latest_error
        FROM boundary LEFT JOIN flows USING (update_id)
        CROSS JOIN recent_errors
        WHERE boundary.timestamp <= current_timestamp()
    """).first()


def permits_vacuum(progress):
    if (progress is None or progress["state"] != "COMPLETED"
            or progress["latest_age_hours"] is None
            or not 0 <= progress["latest_age_hours"] < 36
            or progress["prior_success"] is None
            or progress["completed_flows"] != sum(name.startswith(f"{PIPELINE}.") for name in TABLES)
            or (progress["latest_error"] is not None
                and progress["latest_error"] >= progress["prior_success"])):
        return False
    gap = progress["latest_success"] - progress["prior_success"]
    return 0 < gap.total_seconds() < 168 * 3600


def input_backlog():
    pending = {}
    for stream in ("adt", "triage", "vitals", "chief_complaints"):
        bronze_table = f"{PIPELINE}.bronze_{stream}"
        landing = f"/Volumes/{catalog}/{pipeline_schema}/{landing_volume}/events/{stream}/"
        path_pattern = f"^.*?/events/{stream}/(.+)$"
        counts = spark.sql(f"""
            WITH state AS (
              SELECT regexp_extract(path, '[^/]+$', 0) AS filename,
                     MIN(regexp_extract(path, '{path_pattern}', 1)) AS relative_path,
                     COUNT(*) AS receipt_count,
                     COUNT_IF(commit_time IS NULL OR
                       (ingestion_state IS NOT NULL AND ingestion_state <> 'INGESTED')) AS unsettled
              FROM cloud_files_state(TABLE({bronze_table}))
              GROUP BY regexp_extract(path, '[^/]+$', 0)
            ), files AS (
              SELECT regexp_extract(path, '[^/]+$', 0) AS filename,
                     MIN(regexp_extract(path, '{path_pattern}', 1)) AS relative_path,
                     COUNT(*) AS file_count
              FROM read_files('{landing}', format => 'binaryFile')
              WHERE endswith(path, '.json')
              GROUP BY regexp_extract(path, '[^/]+$', 0)
            )
            SELECT COALESCE(SUM(files.file_count), 0) AS files,
                   COUNT_IF(files.file_count <> 1 OR state.filename IS NULL
                            OR state.receipt_count <> 1 OR state.unsettled <> 0
                            OR files.relative_path = '' OR files.relative_path <> state.relative_path) AS pending
            FROM files LEFT JOIN state USING(filename)
        """).first()
        if (counts is None or counts["files"] is None or counts["files"] <= 0
                or counts["pending"] is None or counts["pending"] < 0):
            raise RuntimeError(f"Cannot certify landing inventory for {stream}")
        pending[stream] = counts["pending"]
    return pending


def maintain_tables():
    details = {}
    for table_fqn in TABLES:
        if not spark.catalog.tableExists(table_fqn):
            print(f"SKIPPED (missing): {table_fqn}")
            raise RuntimeError(f"Maintenance incomplete: missing table {table_fqn}")
        row = spark.sql(f"DESCRIBE DETAIL {table_fqn}").first()
        if row is None or row["format"] != "delta" or row["numFiles"] is None:
            raise RuntimeError(f"Maintenance requires Delta file metadata for {table_fqn}")
        details[table_fqn] = row["numFiles"]

    try:
        progress = checkpoint_health(f"{PIPELINE}.bronze_adt")
        backlog = input_backlog()
        print(f"Unsettled landing files by stream: {backlog}")
    except Exception as error:
        # Event-log permissions and transient SQL failures must never become
        # permission to vacuum. Compaction remains safe without this check.
        print(f"Lakeflow progress unavailable: {type(error).__name__}.")
        progress = None
        backlog = None
    can_vacuum = (
        consumer_retention_verified
        and permits_vacuum(progress)
        and backlog is not None
        and all(count == 0 for count in backlog.values())
    )
    if not can_vacuum:
        print("VACUUM skipped: consumer retention, completed flows, or landing backlog not fully verified.")

    for table_fqn, file_count in details.items():
        actions = []
        if file_count >= 32:
            spark.sql(f"OPTIMIZE {table_fqn}").collect()
            actions.append("OPTIMIZE")
        if can_vacuum:
            spark.sql(f"VACUUM {table_fqn} RETAIN 168 HOURS").collect()
            actions.append("VACUUM")
        print(f"MAINTAINED: {table_fqn} files={file_count} actions={','.join(actions) or 'none'}")


# The default UTC Sunday window shares the daily job and its concurrency guard.
dbutils.widgets.text("maintenance_day_utc", "6", "UTC weekday (0=Monday, 6=Sunday)")
maintenance_day = dbutils.widgets.get("maintenance_day_utc")
if maintenance_day not in set("0123456"):
    raise ValueError("maintenance_day_utc must be an integer from 0 to 6")
if datetime.now(timezone.utc).weekday() == int(maintenance_day):
    maintain_tables()
else:
    print("Delta maintenance skipped: outside the configured UTC weekday.")
