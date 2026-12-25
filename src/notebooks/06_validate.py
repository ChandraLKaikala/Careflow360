# Databricks notebook source
# MAGIC %md
# MAGIC # CareFlow360 — Deployment validation
# MAGIC Read-only aggregate checks. This is a synthetic portfolio project, not a clinical system.

# COMMAND ----------

import json
import math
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


def safe_identifier(raw):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", raw):
        raise ValueError(f"Invalid Unity Catalog identifier: {raw!r}")
    return raw


catalog = safe_identifier(widget("catalog", spark.sql("SELECT current_catalog() AS c").first()["c"]))
schema = safe_identifier(widget("schema", "careflow360"))
landing_volume = safe_identifier(widget("landing_volume", "landing"))
bronze_schema = safe_identifier(widget("bronze_schema", "careflow360_bronze"))
silver_schema = safe_identifier(widget("silver_schema", "careflow360_silver"))
gold_schema = safe_identifier(widget("gold_schema", "careflow360_gold"))
layout = widget("layout", "auto").lower()
max_snapshot_age_hours = float(widget("max_snapshot_age_hours", "36"))
expected_run_id = widget("expected_run_id", "").strip()
expected_new_patients_raw = widget("expected_new_patients", "").strip()
allow_intake_backlog = widget("allow_intake_backlog", "false") == "true"
# Both values must arrive together. Missing upstream task values must fail,
# not quietly disable the insert checks.
if bool(expected_run_id) != bool(expected_new_patients_raw):
    raise ValueError("expected_run_id and expected_new_patients must both be supplied")
if expected_run_id:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", expected_run_id):
        raise ValueError(f"Invalid expected_run_id: {expected_run_id!r}")
    if not expected_new_patients_raw.isdigit() or int(expected_new_patients_raw) < 1:
        raise ValueError("expected_new_patients must be a positive integer")
    expected_new_patients = int(expected_new_patients_raw)
else:
    # A scheduled run must NEVER silently skip the manifest-based insert
    # checks. Both expected task values missing is a pipeline configuration
    # error unless explicitly opted out for interactive/manual runs.
    expected_new_patients = None
    if widget("allow_missing_expected_values", "false").lower() != "true":
        raise ValueError(
            "expected_run_id/expected_new_patients are missing: the generator's "
            "task values are required to validate the insert contract. Supply "
            "them, or set widget allow_missing_expected_values=true for "
            "interactive runs."
        )
if layout not in {"auto", "split", "unified"}:
    raise ValueError("layout must be auto, split, or unified")
if not math.isfinite(max_snapshot_age_hours) or max_snapshot_age_hours <= 0:
    raise ValueError("max_snapshot_age_hours must be finite and positive")


def table(schema_name, name):
    return f"{catalog}.{schema_name}.{name}"


def verify_prediction_pair_grain(prediction_table_name):
    """Prediction grain contract: one row per unique non-null encounter pair.

    triage_predictions is append-only at (patient_id, encounter_id) grain.
    Duplicate pairs or null keys fan out every downstream join
    (triage_model_quality, triage_predictions_current) and would silently
    defeat the composite-key insert-only merge in the ML notebook, so
    surface them as hard validation failures here.
    """
    failures = []
    duplicates = (
        spark.table(prediction_table_name)
        .groupBy("patient_id", "encounter_id")
        .count()
        .where(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicates:
        failures.append(
            "Batch predictions contain duplicate (patient_id, encounter_id) rows"
        )
    invalid_keys = (
        spark.table(prediction_table_name)
        .where("patient_id IS NULL OR encounter_id IS NULL OR trim(patient_id) = '' "
               "OR trim(encounter_id) = '' OR trim(patient_id) <> patient_id "
               "OR trim(encounter_id) <> encounter_id")
        .limit(1)
        .count()
    )
    if invalid_keys:
        failures.append(
            "Batch predictions contain null, blank or noncanonical patient_id or encounter_id keys"
        )
    return failures


# Auto-detect the presentation views that the DAB creates.
if layout == "auto":
    layout = "split" if spark.catalog.tableExists(table(gold_schema, "patient_360")) else "unified"

bronze = ["triage", "vitals", "adt", "chief_complaints"]
silver = ["triage", "triage_quarantine", "event_rejections", "vitals", "adt", "chief_complaints", "patient_location_history"]
gold = [
    "patient_360", "hospital_command_center", "department_hourly", "live_alerts",
    "triage_training", "triage_predictions", "policy_chunks",
]

if layout == "split":
    required = (
        [table(bronze_schema, name) for name in bronze]
        + [table(silver_schema, name) for name in silver]
        + [table(gold_schema, name) for name in gold]
    )
    triage = table(silver_schema, "triage")
    patient = table(gold_schema, "patient_360")
    command = table(gold_schema, "hospital_command_center")
    prediction = table(gold_schema, "triage_predictions")
else:
    required = (
        [table(schema, "bronze_" + name) for name in bronze]
        + [table(schema, "silver_" + name) for name in silver]
        + [table(schema, "gold_" + name) for name in gold]
    )
    triage = table(schema, "silver_triage")
    patient = table(schema, "gold_patient_360")
    command = table(schema, "gold_hospital_command_center")
    prediction = table(schema, "gold_triage_predictions")

print(f"Validating CareFlow360 {layout} layout, catalog={catalog}")
errors = []
for name in required:
    if not spark.catalog.tableExists(name):
        errors.append(f"MISSING TABLE: {name}")
        continue
    # Check presence with a bounded read instead of COUNT(*) on every
    # growing pipeline table; exact per-run counts are checked below.
    has_rows = spark.table(name).limit(1).count() > 0
    print(f"{name}: {'nonempty' if has_rows else 'empty'}")
    # Rejection evidence and alerts can legitimately have zero rows. Their
    # absence is still a broken release and must not pass asset validation.
    if not has_rows and not name.endswith(("triage_quarantine", "event_rejections", "live_alerts", "gold_live_alerts")):
        errors.append(f"EMPTY REQUIRED TABLE: {name}")

# COMMAND ----------

if spark.catalog.tableExists(triage):
    invalid = spark.table(triage).where(
        F.col("triage_acuity").isNull() | (~F.col("triage_acuity").between(1, 5))
    ).count()
    if invalid:
        errors.append(f"Silver triage invalid/missing acuity: {invalid}")

if spark.catalog.tableExists(patient):
    counts = spark.table(patient).agg(
        F.count("*").alias("rows"),
        F.countDistinct("patient_id").alias("distinct_ids"),
    ).first()
    print(f"Patient 360: {counts['rows']} rows, {counts['distinct_ids']} distinct patients")
    if counts["rows"] != counts["distinct_ids"]:
        errors.append("Patient 360 must contain exactly one row per non-null patient_id")

if spark.catalog.tableExists(prediction):
    invalid = spark.table(prediction).where(
        F.col("predicted_triage_acuity").isNull()
        | (~F.col("predicted_triage_acuity").between(1, 5))
    ).count()
    if invalid:
        errors.append(f"Invalid batch prediction labels: {invalid}")
    pair_failures = verify_prediction_pair_grain(prediction)
    if pair_failures:
        errors.extend(pair_failures)
    else:
        print("Prediction grain: one row per unique non-null (patient_id, encounter_id)")
    # The ML task creates the model analytics views right after the
    # prediction write; a missing view AFTER training is a broken release
    # (fresh installs defer them until the first ML run, hence layout gate).
    if layout == "split":
        for _view in ("triage_model_quality", "triage_predictions_current"):
            if not spark.catalog.tableExists(table(gold_schema, _view)):
                errors.append(f"Missing model analytics view after training: {_view}")

def bed_conflict_summary(spark, patient_table):
    """Return one aggregate; never collect patient-ID arrays to the driver."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", patient_table):
        raise ValueError("Invalid Patient 360 table")
    result = spark.sql(f"""
        WITH occupied AS (
          SELECT patient_id, current_bed_id,
                 CASE WHEN current_bed_id RLIKE '^(ED|OBS|MED|SUR|ICU|TEL)-[0-9]{{3}}$'
                      THEN NULL ELSE current_department END AS bed_scope
          FROM {patient_table}
          WHERE is_currently_admitted = TRUE AND current_bed_id IS NOT NULL
        ), conflicting AS (
          SELECT current_bed_id, bed_scope,
                 COUNT(DISTINCT patient_id) AS patients,
                 MAX(CASE WHEN instr(patient_id, '-') > 0 THEN 1 ELSE 0 END) AS has_new_era
          FROM occupied
          GROUP BY current_bed_id, bed_scope
          HAVING COUNT(DISTINCT patient_id) > 1
        )
        SELECT COALESCE(SUM(has_new_era),0) AS new_era_beds,
               COALESCE(SUM(CASE WHEN has_new_era=0 THEN 1 ELSE 0 END),0) AS legacy_beds,
               COALESCE(SUM(CASE WHEN has_new_era=0 THEN patients ELSE 0 END),0) AS legacy_patients
        FROM conflicting
    """).first()
    if result is None or any(result[name] is None or result[name] < 0
                             for name in ("new_era_beds", "legacy_beds", "legacy_patients")):
        raise RuntimeError("Bed occupancy conflict summary is unavailable")
    return result


if spark.catalog.tableExists(prediction) and spark.catalog.tableExists(patient):
    # Current-encounter prediction coverage: every (patient_id, encounter_id)
    # pair in Patient 360 must have its own stored prediction row. The
    # prediction table is append-only per encounter, so a returning patient's
    # earlier encounters keep their history while the CURRENT encounter must
    # still be scored by its own row.
    uncovered = (
        spark.table(patient).select("patient_id", "encounter_id").distinct()
        .join(
            spark.table(prediction).select("patient_id", "encounter_id").distinct(),
            ["patient_id", "encounter_id"], "left_anti",
        )
        .limit(1).count()
    )
    if uncovered and allow_intake_backlog and expected_run_id:
        # The separate manifest checks below still require the scheduled cohort.
        print("Prediction coverage: the model task reported an older backlog after bounded scoring")
    elif uncovered:
        errors.append(
            "Prediction coverage gap: current Patient 360 encounters without their own stored prediction"
        )
    else:
        print("Prediction coverage: every current encounter has its own stored prediction")

    # Bed-occupancy rule: two currently-admitted patients sharing one bed is
    # physically impossible. Legacy-only conflicts remain a WARNING (they do
    # not age out and must not fail the nightly job); a conflict involving any
    # NEW-era patient means the generator shared a bed between live patients
    # and is a hard ERROR.
    conflict_summary = bed_conflict_summary(spark, patient)
    new_era_beds = conflict_summary["new_era_beds"]
    legacy_beds = conflict_summary["legacy_beds"]
    if new_era_beds:
        errors.append(
            f"Bed occupancy regression: {new_era_beds} bed(s) hold multiple concurrently-admitted "
            "patients, including a new-era patient; the generator must never assign the same bed to two live patients"
        )
    if legacy_beds:
        print(
            f"WARNING: {legacy_beds} beds currently hold more than one admitted patient "
            f"({conflict_summary['legacy_patients']} patients involved). Expected only in legacy synthetic data."
        )
    if not new_era_beds and not legacy_beds:
        print("Bed occupancy: at most one currently-admitted patient per bed")

if spark.catalog.tableExists(command):
    freshness = spark.table(command).agg(
        F.count("*").alias("row_count"),
        F.max("snapshot_ts").alias("latest_ts"),
        ((F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.max("snapshot_ts"))) / 3600.0).alias("age_hours"),
    ).first()
    if freshness["row_count"] != 1:
        errors.append("Command-center KPI must contain exactly one snapshot row")
    if freshness["latest_ts"] is None:
        errors.append("Missing command-center KPI snapshot")
    else:
        age = float(freshness["age_hours"])
        print(f"Snapshot age: {age:.2f} hours")
        if age > max_snapshot_age_hours:
            errors.append(f"KPI snapshot older than {max_snapshot_age_hours} hours")
        if age < -1:
            errors.append("Command-center KPI snapshot is unexpectedly future-dated")

# COMMAND ----------

def expected_stream_counts_from_manifest(run_id, patient_count, catalog_name, schema_name, volume_name):
    """Read the immutable generator manifest and verify the exact run contract."""
    from datetime import datetime, timedelta, timezone
    import math
    import re
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", run_id):
        raise ValueError("Invalid generator run identity")
    if any(not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name)
           for name in (catalog_name, schema_name, volume_name)):
        raise ValueError("Invalid generator manifest path identifier")
    if type(patient_count) is not int or not 50 <= patient_count <= 2000:
        raise ValueError("Invalid generator patient count")
    manifest_path = (
        f"/Volumes/{catalog_name}/{schema_name}/{volume_name}/manifests/{run_id}.json"
    )
    text = dbutils.fs.head(manifest_path, 65536)
    if not isinstance(text, str) or len(text.encode("utf-8")) >= 65536:
        raise RuntimeError("Generator manifest exceeds byte budget")
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise RuntimeError("Duplicate generator manifest JSON key")
            result[key] = value
        return result
    def reject_constant(_):
        raise RuntimeError("Non-finite generator manifest value")

    manifest = json.loads(text, object_pairs_hook=unique_pairs, parse_constant=reject_constant)
    if (not isinstance(manifest, dict) or manifest.get("run_id") != run_id
            or type(manifest.get("num_patients")) is not int
            or manifest["num_patients"] != patient_count):
        raise RuntimeError(
            f"Generator manifest disagrees with job task values for run {run_id}"
        )
    counts = manifest.get("rows")
    names = ("triage", "vitals", "adt", "chief_complaints")
    if type(manifest.get("format_version")) is not int or manifest["format_version"] != 1:
        raise RuntimeError("Unsupported generator manifest format version")
    if not isinstance(counts, dict) or counts.keys() != set(names):
        raise RuntimeError("Generator manifest must have exactly four stream row counts")
    bounds = {"triage": (1, 1), "vitals": (3, 7), "adt": (1, 3), "chief_complaints": (1, 1)}
    for name, (minimum, maximum) in bounds.items():
        value = counts[name]
        if type(value) is not int or not minimum * patient_count <= value <= maximum * patient_count:
            raise RuntimeError(f"Generator manifest has invalid {name} count: {value!r}")
    batch_count = manifest.get("num_batches")
    batches = manifest.get("batches")
    if (type(batch_count) is not int or not 1 <= batch_count <= 50
            or not isinstance(batches, dict) or batches.keys() != set(names)):
        raise RuntimeError("Invalid generator batch inventory")
    timestamp = manifest.get("generated_at_utc")
    try:
        generated_at = datetime.fromisoformat(timestamp) if isinstance(timestamp, str) and timestamp.endswith("Z") else None
    except ValueError as error:
        raise RuntimeError("Invalid generator manifest timestamp") from error
    if generated_at is None or generated_at > datetime.now(timezone.utc) + timedelta(minutes=5):
        raise RuntimeError("Invalid generator manifest timestamp")
    generated_batches = math.ceil(patient_count / math.ceil(patient_count / batch_count))
    delay = manifest.get("seconds_between_batches")
    if (type(delay) not in (int, float) or not 0 <= delay <= 300
            or delay * (generated_batches - 1) > 300):
        raise RuntimeError("Generator manifest delay exceeds its waiting budget")
    paths = {f"batch_{run_id}_{index:04d}.json" for index in range(generated_batches)}
    for entries in batches.values():
        if (not isinstance(entries, dict) or entries.keys() != paths
                or any(not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value)
                       for value in entries.values())):
            raise RuntimeError("Invalid generator batch names or digests")
    return {name: counts[name] for name in names}


def verify_new_patient_inserts(expected_run_id, expected_new_patients, assets):
    """Fail if this scheduled run did not add one unique row per patient.

    A new run ID makes patient IDs non-overlapping across job executions.
    Auto Loader/Gold materialized views then INSERT these as new patients,
    while SCD2 continues to track changes to existing encounters.
    """
    prefix = f"P{expected_run_id}-"
    failures = []
    for asset in assets:
        if len(asset) == 2:
            layer, name = asset
            expected_rows = expected_new_patients
        else:
            layer, name, expected_rows = asset
        if not spark.catalog.tableExists(name):
            failures.append(f"{layer}: missing table {name}")
            continue
        counts = (
            spark.table(name)
            .where(F.col("patient_id").startswith(prefix))
            .agg(
                F.count("*").alias("rows"),
                F.countDistinct("patient_id").alias("unique_patients"),
            )
            .first()
        )
        if counts is None or any(type(counts[field]) is not int or counts[field] < 0 for field in ("rows", "unique_patients")):
            failures.append(f"{layer}: invalid inserted cohort count evidence")
            continue
        rows = counts["rows"]
        unique_patients = counts["unique_patients"]
        print(f"Run {expected_run_id}: {layer} inserted rows={rows}, distinct_patients={unique_patients}")
        if unique_patients != expected_new_patients or rows != expected_rows:
            failures.append(
                f"{layer}: expected rows={expected_rows}, patients={expected_new_patients} "
                f"for run {expected_run_id}, got rows={rows}, distinct={unique_patients}"
            )
    return failures


def verify_stream_event_identity(bronze_table, silver_table, run_id):
    """Reconcile the generated cohort's event identities, not just row totals."""
    for name in (bronze_table, silver_table):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", name):
            raise ValueError("Expected a three-part event table identifier")
        if not spark.catalog.tableExists(name):
            return [f"Event reconciliation cannot read {name}"]
    # Both schema layouts expose these unmodified input columns. Compare them
    # in the existing set differences, excluding Silver-only derived columns.
    payload = {
        "triage": ("arrival_mode, arrival_hour, arrival_day, age, sex, systolic_bp, diastolic_bp, "
                   "heart_rate, respiratory_rate, temperature_c, spo2, gcs_total, pain_score, "
                   "num_prior_visits, triage_acuity"),
        "vitals": ("heart_rate, spo2, systolic_bp, diastolic_bp, temperature_c, respiratory_rate, "
                   "fall_detected"),
        "adt": "event_type, department, bed_id, operation",
        "chief_complaints": "chief_complaint_raw",
    }
    stream = bronze_table.rsplit(".", 1)[1].removeprefix("bronze_")
    if stream not in payload or silver_table.rsplit(".", 1)[1].removeprefix("silver_") != stream:
        raise ValueError("Expected matching Bronze and Silver event streams")
    columns = f"event_id, patient_id, encounter_id, event_ts, {payload[stream]}, source, _ingest_ts, _source_file"
    counts = spark.sql(f"""
        WITH b AS (
            SELECT {columns}
            FROM {bronze_table} WHERE startswith(patient_id, :prefix)
        ), s AS (
            SELECT {columns}
            FROM {silver_table} WHERE startswith(patient_id, :prefix)
        )
        SELECT
          (SELECT count(*) - count(DISTINCT event_id) FROM b) AS bronze_extra_ids,
          (SELECT count(*) - count(DISTINCT event_id) FROM s) AS silver_extra_ids,
          (SELECT count(*) FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM s)) AS bronze_only,
          (SELECT count(*) FROM (SELECT * FROM s EXCEPT ALL SELECT * FROM b)) AS silver_only
    """, args={"prefix": f"P{run_id}-"}).first()
    if counts is None:
        return [f"Event reconciliation returned no result for {bronze_table}"]
    fields = ("bronze_extra_ids", "silver_extra_ids", "bronze_only", "silver_only")
    if any(type(counts[field]) is not int or counts[field] < 0 for field in fields):
        return [f"Event reconciliation returned incomplete counts for {bronze_table}"]
    failures = {field: int(counts[field]) for field in fields if counts[field] != 0}
    if failures:
        return [f"Event identity mismatch for {bronze_table}: {failures}"]
    return []


def validate_replay_adt(table_name, expected_run_id, expected_patients):
    if not isinstance(table_name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", table_name):
        raise ValueError("Expected a three-part ADT table identifier")
    # Only the manifest-scoped synthetic generator cohort follows this fixed lifecycle.
    counts = spark.sql(f"""
        WITH encounters AS (
          SELECT patient_id, encounter_id,
                 count_if(event_type = 'A01_ADMIT') AS admits,
                 count_if(event_type = 'A02_TRANSFER') AS transfers,
                 count_if(event_type = 'A03_DISCHARGE') AS discharges,
                 count_if(event_type = 'A03_DISCHARGE' AND bed_id IS NOT NULL) AS discharge_with_bed,
                 count_if(event_type IS NULL OR event_type NOT IN ('A01_ADMIT','A02_TRANSFER','A03_DISCHARGE')) AS invalid_type,
                 count_if(encounter_id IS NULL OR trim(encounter_id) = '' OR event_ts IS NULL) AS invalid_identity,
                 min(CASE WHEN event_type = 'A01_ADMIT' THEN event_ts END) AS admitted_at,
                 min(CASE WHEN event_type = 'A02_TRANSFER' THEN event_ts END) AS first_transfer,
                 max(CASE WHEN event_type = 'A02_TRANSFER' THEN event_ts END) AS last_transfer,
                 min(CASE WHEN event_type = 'A03_DISCHARGE' THEN event_ts END) AS discharged_at,
                 count_if(department IS NULL OR trim(department) = '') AS invalid_department,
                 max(CASE WHEN event_type = 'A01_ADMIT' THEN department END) AS admitted_department,
                 max(CASE WHEN event_type = 'A02_TRANSFER' THEN department END) AS transfer_department,
                 max(CASE WHEN event_type = 'A03_DISCHARGE' THEN department END) AS discharged_department
          FROM {table_name}
          WHERE startswith(patient_id, :prefix)
          GROUP BY patient_id, encounter_id
        )
        SELECT count(*) AS total, count(DISTINCT patient_id) AS unique_patients,
               count_if(admits <> 1 OR transfers > 1 OR discharges > 1 OR discharge_with_bed > 0
                        OR invalid_type > 0 OR invalid_identity > 0
                        OR invalid_department > 0 OR admitted_department <> 'Emergency'
                        OR transfer_department = admitted_department
                        OR (discharges = 1 AND discharged_department <> coalesce(transfer_department, admitted_department))
                        OR first_transfer <= admitted_at
                        OR discharged_at <= admitted_at
                        OR last_transfer >= discharged_at) AS invalid
        FROM encounters
    """, args={"prefix": f"P{expected_run_id}-"}).first()
    if (counts is None or any(type(counts[field]) is not int or counts[field] < 0
                              for field in ("total", "unique_patients", "invalid"))
            or max(counts["invalid"], counts["unique_patients"]) > counts["total"]):
        return ["ADT lifecycle returned invalid count evidence"]
    total, patients, invalid = counts["total"], counts["unique_patients"], counts["invalid"]
    print(f"Run {expected_run_id}: ADT lifecycle encounters={total}, patients={patients}, invalid={invalid}")
    if total != expected_patients or patients != total or invalid:
        return [f"ADT lifecycle failed: expected {expected_patients} patients each with one valid encounter, "
                f"got {total} encounters across {patients} patients with {invalid} violations"]
    return []


if expected_new_patients is not None:
    # Check the real generator manifest, not only that a patient_id prefix exists:
    # a run may ingest all triage rows while losing its ADT/vitals or complaints.
    expected_rows = expected_stream_counts_from_manifest(
        expected_run_id, expected_new_patients, catalog, schema, landing_volume
    )
    streams = ("triage", "vitals", "adt", "chief_complaints")
    if layout == "split":
        insert_assets = [
            (f"bronze_{name}", table(bronze_schema, name), expected_rows[name])
            for name in streams
        ] + [
            (f"silver_{name}", table(silver_schema, name), expected_rows[name])
            for name in streams
        ]
    else:
        insert_assets = [
            (f"bronze_{name}", table(schema, "bronze_" + name), expected_rows[name])
            for name in streams
        ] + [
            (f"silver_{name}", table(schema, "silver_" + name), expected_rows[name])
            for name in streams
        ]
    insert_assets += [
        ("gold_patient_360", patient, expected_new_patients),
        ("gold_triage_predictions", prediction, expected_new_patients),
    ]
    errors.extend(verify_new_patient_inserts(
        expected_run_id, expected_new_patients, insert_assets
    ))
    for name in streams:
        bronze_event_table = table(bronze_schema, name) if layout == "split" else table(schema, "bronze_" + name)
        silver_event_table = table(silver_schema, name) if layout == "split" else table(schema, "silver_" + name)
        errors.extend(verify_stream_event_identity(bronze_event_table, silver_event_table, expected_run_id))
    silver_adt_table = table(silver_schema, "adt") if layout == "split" else table(schema, "silver_adt")
    if spark.catalog.tableExists(silver_adt_table):
        errors.extend(validate_replay_adt(silver_adt_table, expected_run_id, expected_new_patients))

# COMMAND ----------

if errors:
    for error in errors:
        print("FAIL:", error)
    raise RuntimeError(f"CareFlow360 failed {len(errors)} validation checks")

print("PASS: required assets, Patient 360 grain, acuity ranges and KPI freshness")
print("These engineering tests do not establish clinical safety or production reliability.")
