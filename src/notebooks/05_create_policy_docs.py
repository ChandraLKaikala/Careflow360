# Databricks notebook source
# MAGIC %md
# MAGIC # Prepare synthetic hospital operations policy chunks
# MAGIC These are fabricated training/demo documents, not actual clinical policies.

# COMMAND ----------

def widget(name, default):
    try:
        dbutils.widgets.text(name, str(default), name)
    except Exception:
        pass
    try:
        return dbutils.widgets.get(name)
    except Exception:
        return str(default)

# The DAB Gold presentation layout writes `policy_chunks`.
# The older one-schema quickstart writes `gold_policy_chunks`.
# The job passes policy_table_name explicitly to avoid changing this on deploy.
import re

catalog = widget("catalog", spark.sql("SELECT current_catalog() AS c").first()["c"])
schema = widget("schema", "careflow360_gold")
default_table = "policy_chunks" if schema.endswith("_gold") else "gold_policy_chunks"
policy_table_name = widget("policy_table_name", default_table)
for label, ident in (("catalog", catalog), ("schema", schema), ("policy_table_name", policy_table_name)):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident):
        raise ValueError(f"Unsafe {label} identifier: {ident!r}")
table_name = f"{catalog}.{schema}.{policy_table_name}"

# COMMAND ----------

policies = [
    ("POL-001", "ICU Capacity Escalation", "When ICU staffed-bed utilization reaches the local escalation threshold, the hospital operations lead reviews expected discharges, step-down candidates, staffing constraints, and incoming critical-care demand. Escalation actions and ownership must be recorded in the operations log."),
    ("POL-002", "Emergency Department Surge", "During emergency-department surge conditions, operations staff review arrivals, waiting-room load, treatment-space availability, staffing, pending admissions, and discharge barriers. The command center coordinates non-clinical capacity actions and documents decisions."),
    ("POL-003", "Bed Assignment Operations", "Bed assignment should consider department capability, bed readiness, isolation requirements supplied by approved clinical systems, staffing availability, and existing placement priorities. CareFlow360 does not independently make clinical placement decisions."),
    ("POL-004", "Discharge Coordination", "For expected discharges, the operations team tracks transportation, pharmacy completion, follow-up scheduling, documentation status, and other workflow dependencies. Unresolved operational blockers should be assigned to an owner and reviewed during capacity huddles."),
    ("POL-005", "Data Quality Escalation", "Records with missing patient identifiers, invalid timestamps, or materially invalid operational measurements are quarantined from trusted analytics. Data engineering reviews rejected records and documents remediation before replay."),
    ("POL-006", "Synthetic Data Use", "The CareFlow360 demonstration environment contains synthetic or public training data only. It must not be used for real patient care, diagnosis, treatment decisions, or storage of protected health information."),
]

rows = []
for doc_id, title, text in policies:
    sentences = [s.strip() for s in text.split(".") if s.strip()]
    for i in range(0, len(sentences), 2):
        chunk = ". ".join(sentences[i:i+2]) + "."
        rows.append((f"{doc_id}-C{i//2+1:02d}", doc_id, title, chunk, "synthetic_demo_policy"))

policy_df = spark.createDataFrame(rows, ["chunk_id", "document_id", "title", "text", "source"])

# Never overwrite/drop-recreate the table: optional AI Search Delta Sync may
# depend on its stable table identity and Change Data Feed history.
def verify_policy_chunk_identity(spark, target_name, incoming):
    """Do not overwrite another source's chunk or silently retain retired demo text."""
    incoming.createOrReplaceTempView("_careflow_reviewed_policy_chunks")
    try:
        duplicate = spark.sql(f"""
            SELECT trim(chunk_id) AS normalized_chunk_id FROM {target_name}
            GROUP BY trim(chunk_id)
            HAVING count_if(chunk_id IS NULL OR trim(chunk_id) = '' OR trim(chunk_id) <> chunk_id) > 0
                OR COUNT(*) <> 1 LIMIT 1
        """).first()
        if duplicate is not None:
            raise RuntimeError("Existing policy chunk identities are ambiguous")
        collision = spark.sql(f"""
            SELECT t.chunk_id FROM {target_name} t
            JOIN _careflow_reviewed_policy_chunks s ON t.chunk_id=s.chunk_id
            WHERE NOT (t.source <=> s.source AND t.document_id <=> s.document_id)
            LIMIT 1
        """).first()
        if collision is not None:
            raise RuntimeError("Reviewed policy chunk collides with a different source or document")
        retired = spark.sql(f"""
            SELECT t.chunk_id FROM {target_name} t
            LEFT ANTI JOIN _careflow_reviewed_policy_chunks s ON t.chunk_id=s.chunk_id
            WHERE t.source='synthetic_demo_policy' LIMIT 1
        """).first()
        if retired is not None:
            raise RuntimeError("Retired demo policy chunks require reviewed CDF-compatible retirement")
    finally:
        spark.catalog.dropTempView("_careflow_reviewed_policy_chunks")


def upsert_policy_chunks(spark, target_name, incoming):
    created = not spark.catalog.tableExists(target_name)
    if created:
        # Create the table EMPTY and enable CDF BEFORE any data lands, so
        # the initial insert itself is captured in the change feed (enabling
        # CDF after the first insert would silently omit those rows).
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {target_name} (
                chunk_id STRING, document_id STRING, title STRING,
                text STRING, source STRING
            ) USING DELTA
            TBLPROPERTIES (delta.enableChangeDataFeed = true)
        """)
    target = spark.table(target_name)
    required = ["chunk_id", "document_id", "title", "text", "source"]
    if sorted(target.dtypes) != sorted((name, "string") for name in required):
        raise RuntimeError(f"Existing policy table schema differs: {target_name}")
    detail = spark.sql(f"DESCRIBE DETAIL {target_name}").first()
    if detail is None or detail["format"] != "delta":
        raise RuntimeError(f"Policy chunks require an existing Delta table: {target_name}")
    verify_policy_chunk_identity(spark, target_name, incoming)
    cdf = spark.sql(f"SHOW TBLPROPERTIES {target_name} ('delta.enableChangeDataFeed')").first()
    if cdf is None or cdf["value"] != "true":
        spark.sql(f"ALTER TABLE {target_name} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    # Only the small source is required to be present. Keep other existing
    # chunks and skip the Delta transaction when source values are unchanged.
    if incoming.select(*required).exceptAll(target.select(*required)).limit(1).isEmpty():
        return "unchanged"
    from delta.tables import DeltaTable

    (DeltaTable.forName(spark, target_name).alias("target")
        .merge(incoming.alias("incoming"), "target.chunk_id = incoming.chunk_id")
        # Preserve CDF continuity; emit change rows only for modified policies.
        .whenMatchedUpdateAll(condition=(
            "target.document_id <=> incoming.document_id "
            "AND target.source <=> incoming.source "
            "AND NOT (target.title <=> incoming.title AND target.text <=> incoming.text)"
        ))
        .whenNotMatchedInsertAll()
        .execute())
    verify_policy_chunk_identity(spark, target_name, incoming)
    if not incoming.select(*required).exceptAll(spark.table(target_name).select(*required)).limit(1).isEmpty():
        raise RuntimeError("Policy chunk write did not reconcile to the reviewed source")
    return "initialized" if created else "merged"


write_mode = upsert_policy_chunks(spark, table_name, policy_df)
print("Policy table:", table_name, "mode:", write_mode, "source chunks:", len(rows))
