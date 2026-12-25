# Databricks notebook source
# MAGIC %md
# MAGIC # 10 — Conditional Delta maintenance
# MAGIC Weekly audit of the 13 owned Delta tables. Check recent Lakeflow
# MAGIC progress and managed-volume file receipts before VACUUM.
# MAGIC Compact tables with at least 32 files.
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
    # Lakeflow emits executor timings after COMPLETED. Match only the observed
    # compact, status-free payload. Unknown formats remain in the ranking.
    # Rank before checking identities and clock bounds. A newer invalid
    # observation must not reveal an older completion as the current state.
    milliseconds = r'(?:0|[1-9][0-9]{0,17})'
    executor_times = (
        r'^[{]"flow_progress":[{]"metrics":[{]"executor_time_ms":' + milliseconds
        + r',"executor_cpu_time_ms":' + milliseconds + r'[}][}][}]$'
    )
    return spark.sql(f"""
        WITH updates AS (
          SELECT timestamp,
                 origin.update_id AS update_id,
                 get_json_object(details, '$.update_progress.state') AS state,
                 dense_rank() OVER (PARTITION BY origin.update_id ORDER BY timestamp DESC) AS rank,
                 count(*) OVER (PARTITION BY origin.update_id, timestamp) AS tied
          FROM event_log(TABLE({pipeline_table}))
          WHERE event_type = 'update_progress'
            AND timestamp >= current_timestamp() - INTERVAL 14 DAYS
        ), latest AS (
          SELECT max(state) AS state, max(timestamp) AS timestamp, max(update_id) AS update_id
          FROM updates WHERE rank = 1 AND timestamp = (SELECT max(timestamp) FROM updates)
          HAVING count(*) = 1 AND max(tied) = 1
        ), prior_candidates AS (
          SELECT latest.state, latest.timestamp, latest.update_id,
                 prior.timestamp AS prior_success, prior.update_id AS prior_update_id, prior.tied,
                 dense_rank() OVER (ORDER BY prior.timestamp DESC) AS recency,
                 count(*) OVER (PARTITION BY prior.timestamp) AS completions_at_time
          FROM latest JOIN updates prior
            ON prior.rank = 1 AND prior.state = 'COMPLETED' AND prior.timestamp < latest.timestamp
        ), boundary AS (
          SELECT * FROM prior_candidates prior
          WHERE prior.recency = 1 AND prior.tied = 1 AND prior.completions_at_time = 1
        ), flow_updates AS (
          SELECT origin.update_id AS update_id, origin.flow_name AS flow_name, timestamp,
                 get_json_object(details, '$.flow_progress.status') AS status,
                 dense_rank() OVER (PARTITION BY origin.update_id, origin.flow_name
                                    ORDER BY timestamp DESC) AS rank
          FROM event_log(TABLE({pipeline_table}))
          WHERE event_type = 'flow_progress'
            AND NOT coalesce(level = 'METRICS' AND details RLIKE '{executor_times}', false)
            AND origin.flow_name IN ({flow_names})
            AND timestamp >= current_timestamp() - INTERVAL 36 HOURS
        ), completed_flow_heads AS (
          SELECT update_id, flow_name FROM flow_updates
          WHERE rank = 1 AND timestamp <= current_timestamp()
          GROUP BY update_id, flow_name
          HAVING count(*) = 1 AND max(status) = 'COMPLETED'
        ), flows AS (
          SELECT update_id, count(*) AS completed_flows
          FROM completed_flow_heads GROUP BY update_id
        ), recent_errors AS (
          SELECT max(timestamp) AS latest_error
          FROM event_log(TABLE({pipeline_table}))
          WHERE level IN ('ERROR', 'FATAL')
            AND timestamp >= current_timestamp() - INTERVAL 14 DAYS
        )
        SELECT boundary.state, boundary.update_id, boundary.prior_update_id,
               current_timestamp() AS observed_at,
               timestampdiff(HOUR, boundary.timestamp, current_timestamp()) AS latest_age_hours,
               timestampdiff(HOUR, boundary.prior_success, current_timestamp()) AS prior_age_hours,
               boundary.prior_success,
               boundary.timestamp AS latest_success,
               coalesce(flows.completed_flows, 0) AS completed_flows,
               recent_errors.latest_error
        FROM boundary LEFT JOIN flows USING (update_id)
        CROSS JOIN recent_errors
        WHERE boundary.timestamp <= current_timestamp()
          -- A completion from one update cannot certify a concurrent writer.
          AND NOT EXISTS (
            SELECT 1 FROM updates
            WHERE rank = 1 AND (state IS NULL OR state NOT IN ('COMPLETED', 'FAILED', 'CANCELED'))
          )
          -- A new flow can be visible before its update_progress event.
          AND NOT EXISTS (
            SELECT 1 FROM flow_updates f WHERE f.timestamp > boundary.timestamp
          )
    """).first()


def permits_vacuum(progress):
    from datetime import datetime
    if (progress is None or progress["state"] != "COMPLETED"
            or any(not isinstance(value, str) or not value or value != value.strip()
                   for value in (progress["update_id"], progress["prior_update_id"]))
            or progress["update_id"] == progress["prior_update_id"]
            or type(progress["latest_age_hours"]) is not int
            or not 0 <= progress["latest_age_hours"] < 36
            # A short interval between updates can still start outside retention.
            # Use whole hours from the same SQL clock, including on the final recheck.
            or type(progress["prior_age_hours"]) is not int
            or not progress["latest_age_hours"] <= progress["prior_age_hours"] < 168
            or any(not isinstance(progress[field], datetime)
                   for field in ("observed_at", "prior_success", "latest_success"))
            or not progress["prior_success"] < progress["latest_success"] <= progress["observed_at"]
            or not 0 <= (progress["observed_at"] - progress["latest_success"]).total_seconds() < 36 * 3600
            or not 0 < (progress["observed_at"] - progress["prior_success"]).total_seconds() < 168 * 3600
            or type(progress["completed_flows"]) is not int
            or progress["completed_flows"] != sum(name.startswith(f"{PIPELINE}.") for name in TABLES)
            or (progress["latest_error"] is not None
                and progress["latest_error"] >= progress["prior_success"])):
        return False
    return all(
        progress[age] == (progress["observed_at"] - progress[timestamp]).total_seconds() // 3600
        for age, timestamp in (("latest_age_hours", "latest_success"), ("prior_age_hours", "prior_success"))
    )


def input_backlog():
    from careflow_support.landing import managed_root
    # Managed AWS checkpoints can record bucket/key without a URI scheme.
    # Bind the resolved prefix as data. Never infer identity from a basename.
    root = managed_root(catalog, pipeline_schema, landing_volume)
    pending = {}
    for stream in ("adt", "triage", "vitals", "chief_complaints"):
        bronze_table = f"{PIPELINE}.bronze_{stream}"
        landing = f"/Volumes/{catalog}/{pipeline_schema}/{landing_volume}/events/{stream}/"
        path_pattern = f"^(?:(?:dbfs|file):/*)?{landing}(.+)$"
        prefix = f"{root}/events/{stream}/" if root else None
        counts = spark.sql(f"""
            WITH parsed_state AS (
              SELECT CASE WHEN startswith(path, :physical_prefix)
                          THEN substr(path, length(:physical_prefix) + 1)
                          ELSE regexp_extract(path, '{path_pattern}', 1) END AS relative_path,
                     commit_time, ingestion_state
              FROM cloud_files_state(TABLE({bronze_table}))
            ), state AS (
              SELECT relative_path, COUNT(*) AS receipt_count,
                     COUNT_IF(commit_time IS NULL OR commit_time > current_timestamp() OR
                       ingestion_state IS NULL OR ingestion_state <> 'INGESTED') AS unsettled
              FROM parsed_state
              WHERE relative_path <> ''
              GROUP BY relative_path
            ), files AS (
              -- Match the generator's directory scan. Bronze has no suffix glob.
              SELECT regexp_extract(path, '{path_pattern}', 1) AS relative_path,
                     COUNT(*) AS file_count
              FROM read_files('{landing}', format => 'binaryFile')
              GROUP BY regexp_extract(path, '{path_pattern}', 1)
            )
            SELECT COALESCE(SUM(files.file_count), 0) AS files,
                   COALESCE(SUM(CASE WHEN files.file_count <> 1 OR state.relative_path IS NULL
                                    OR state.receipt_count <> 1 OR state.unsettled <> 0
                                    OR files.relative_path = '' THEN files.file_count ELSE 0 END), 0) AS pending
            FROM files LEFT JOIN state USING(relative_path)
        """, args={"physical_prefix": prefix}).first()
        if (counts is None or counts["files"] is None or counts["files"] <= 0
                or type(counts["files"]) is not int or type(counts["pending"]) is not int
                or not 0 <= counts["pending"] <= counts["files"]):
            raise RuntimeError(f"Cannot certify landing inventory for {stream}")
        pending[stream] = counts["pending"]
    return pending


def delta_detail(table_fqn):
    from uuid import UUID
    if not spark.catalog.tableExists(table_fqn):
        raise RuntimeError(f"Maintenance incomplete: missing table {table_fqn}")
    row = spark.sql(f"DESCRIBE DETAIL {table_fqn}").first()
    if row is None or row["format"] != "delta" or type(row["numFiles"]) is not int or row["numFiles"] < 0:
        raise RuntimeError(f"Maintenance requires Delta file metadata for {table_fqn}")
    try:
        raw_id = row["id"]
        table_id = UUID(raw_id)
        if not table_id.int or raw_id != str(table_id):
            raise ValueError("noncanonical UUID")
    except (TypeError, ValueError, AttributeError, KeyError) as error:
        raise RuntimeError(f"Maintenance requires a physical Delta ID for {table_fqn}") from error
    return table_id, row["numFiles"]


def maintain_tables():
    details = {name: delta_detail(name) for name in TABLES}
    if len({identity for identity, _ in details.values()}) != len(TABLES):
        raise RuntimeError("Multiple maintenance targets refer to the same physical Delta table")

    def current_files(name):
        identity, file_count = delta_detail(name)
        if identity != details[name][0]:
            raise RuntimeError(f"Physical Delta table changed before maintenance: {name}")
        return file_count

    def vacuum_evidence():
        try:
            backlog = input_backlog()
            print(f"Unsettled landing files by stream: {backlog}")
            # The four landing scans can outlive our earlier progress observation.
            # Read the pipeline head after them, including on the final check.
            progress = checkpoint_health(f"{PIPELINE}.bronze_adt")
            if (permits_vacuum(progress)
                    and set(backlog) == {"adt", "triage", "vitals", "chief_complaints"}
                    and all(type(count) is int and count == 0 for count in backlog.values())):
                return (progress["update_id"], progress["prior_update_id"],
                        progress["latest_success"], progress["prior_success"])
        except Exception as error:
            # Unavailable or malformed evidence never authorizes VACUUM.
            print(f"Lakeflow progress unavailable: {type(error).__name__}.")
        return None

    approved = vacuum_evidence() if consumer_retention_verified else None
    if approved is None:
        print("VACUUM skipped: consumer retention, completed flows, or landing backlog not fully verified.")

    for table_fqn, (_, file_count) in details.items():
        actions = []
        if file_count >= 32 and current_files(table_fqn) >= 32:
            spark.sql(f"OPTIMIZE {table_fqn}").collect()
            actions.append("OPTIMIZE")
        # Compaction or an independent pipeline update may change the evidence.
        # Recheck immediately before each destructive operation; this is not a lock.
        if approved is not None and vacuum_evidence() != approved:
            print("VACUUM skipped for remaining tables: pipeline or backlog evidence changed.")
            approved = None
        if approved is not None:
            current_files(table_fqn)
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
