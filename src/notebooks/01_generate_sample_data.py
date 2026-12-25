# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Generate synthetic hospital event batches
# MAGIC Creates micro-batch JSON files for ADT, triage, bedside vitals and chief complaints.
# MAGIC The data is synthetic and intentionally **not** clinically validated.

# COMMAND ----------

import hashlib
import json
import math
import random
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
try:
    from pyspark.sql.utils import AnalysisException
except ImportError:  # pyspark is not installed in the offline CI harness
    class AnalysisException(Exception):
        """Fallback so the generator imports without pyspark.

        In Databricks the real pyspark AnalysisException is used, so
        load_open_beds() still fails closed on any other error there.
        In CI the fallback never matches anything the fake spark raises,
        which is correct: the fake spark never raises AnalysisException.
        """

# COMMAND ----------

def widget(name, default, label=None):
    try:
        dbutils.widgets.text(name, str(default), label or name)
    except Exception:
        pass
    try:
        return dbutils.widgets.get(name)
    except Exception:
        return str(default)

catalog = widget("catalog", spark.sql("SELECT current_catalog() AS c").first()["c"])
schema = widget("schema", "careflow360")
volume = widget("volume", "landing")
num_patients_setting = widget("num_patients", "100").strip()
cleanup_setting = widget("cleanup_committed_staging_only", "false")
if cleanup_setting not in {"true", "false"}:
    raise ValueError("cleanup_committed_staging_only must be true or false")
cleanup_only = cleanup_setting == "true"
default_run_id = "" if cleanup_only else datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:8]
run_id = widget("run_id", default_run_id)
if cleanup_only and not run_id:
    raise ValueError("Cleanup requires an explicit existing run_id")
if num_patients_setting.lower() == "random":
    # Daily incremental runs may insert a random patient count instead of a
    # fixed 100. Pick inside the quota-safe 50-150 band (still within the
    # 50-2000 guard below) so one run cannot exhaust Free Edition quota.
    # Deterministic per run_id: the run-specific seed is applied BEFORE the
    # count is chosen, so a given run_id always yields the same patient count.
    random.seed(int(hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:16], 16))
    num_patients = random.randint(50, 150)
    print(f"num_patients='random': chose {num_patients} patients for this run")
else:
    num_patients = int(num_patients_setting)
num_batches = int(widget("num_batches", "5"))
max_files_per_stream_update = int(widget("max_files_per_stream_update", "50"))
if not 1 <= max_files_per_stream_update <= 50:
    raise ValueError("max_files_per_stream_update must be between 1 and 50")
seconds_between_batches = float(widget("seconds_between_batches", "0"))
reset_events = widget("reset_events", "false").lower()
if reset_events not in {"true", "false"}:
    raise ValueError("reset_events must be true or false")

identifier = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
for label, value in [("catalog", catalog), ("schema", schema), ("volume", volume)]:
    if not identifier.fullmatch(value):
        raise ValueError(f"Unsafe {label}: {value!r}")

# One interactive replay must not exhaust the serverless notebook's quota.
# The scheduled daily job passes num_patients='random', which resolves to a
# random 50-150 patient count per run before the guards below are applied.
if num_patients < 50 or num_patients > 2000:
    raise ValueError("num_patients must be between 50 and 2000")
if num_batches < 1 or num_batches > 50:
    raise ValueError("num_batches must be between 1 and 50")
if not math.isfinite(seconds_between_batches) or not 0 <= seconds_between_batches <= 300:
    raise ValueError("seconds_between_batches must be between 0 and 300")
# Bound total deliberate waiting, not just each interval. The scheduled
# generator is a finite serverless task, not a continuous event simulator.
patients_per_batch = math.ceil(num_patients / num_batches)
generated_batch_count = math.ceil(num_patients / patients_per_batch)
if seconds_between_batches * (generated_batch_count - 1) > 300:
    raise ValueError("Total microbatch waiting budget must not exceed 300 seconds")
if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", run_id):
    raise ValueError("run_id must contain only letters, numbers, underscore or hyphen (max 40 chars)")

base = f"/Volumes/{catalog}/{schema}/{volume}"
events_root = f"{base}/events"
print("Landing events root:", events_root)

# COMMAND ----------

# Reject invalid parameters BEFORE creating any catalog object: a
# misconfigured replay must not leave behind schemas or volumes it will
# never use. Resetting landing files can invalidate Auto Loader state; a
# daily append job must never delete previously ingested event files.
if reset_events == "true":
    raise ValueError("reset_events=true is disabled: never delete an incremental landing volume")

if not cleanup_only:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`{volume}`")

STREAMS = ("adt", "triage", "vitals", "chief_complaints")
manifest_dir = f"{base}/manifests"
staging_dir = f"{base}/_staging"
staging_root = f"{staging_dir}/{run_id}"
prepared_name = "prepared.json"
MAX_BATCH_BYTES = 4 * 1024 * 1024
if not cleanup_only:
    dbutils.fs.mkdirs(manifest_dir)

FIRST_COMPLAINTS = [
    "chest discomfort and shortness of breath",
    "abdominal pain with nausea",
    "fever and persistent cough",
    "dizziness and weakness",
    "ankle injury after fall",
    "headache with light sensitivity",
    "worsening back pain",
    "vomiting and dehydration",
    "palpitations",
    "minor laceration",
]
DEPARTMENTS = ["Emergency", "Observation", "Medical", "Surgical", "ICU", "Telemetry"]
ARRIVAL_MODES = ["Walk-in", "Ambulance", "Wheelchair", "Police", "Transfer"]
SEXES = ["F", "M", "X"]

# Physical bed capacity per department: (bed-id prefix, bed count).
BED_POOLS = {
    "Emergency": ("ED", 80),
    "Observation": ("OBS", 60),
    "Medical": ("MED", 60),
    "Surgical": ("SUR", 60),
    "ICU": ("ICU", 40),
    "Telemetry": ("TEL", 40),
}


def open_beds_sql(table_name, cutoff):
    """Rank recent ADT events and reserve beds only for open encounters.

    An event older than the cutoff cannot win the descending timestamp
    ranking or reserve a bed. Filter those rows before the window so the
    nightly allocator does not sort the entire history. Keep discharges in
    the window even though their bed_id is NULL, and prefer a discharge
    over a transfer or admission when timestamps tie.
    """
    return f"""
        WITH eligible AS (
            SELECT patient_id, encounter_id, event_id, bed_id, event_type, event_ts,
                   department, _ingest_ts, _source_file
            FROM {table_name}
            WHERE event_ts IS NOT NULL AND _ingest_ts IS NOT NULL
              AND event_ts <= _ingest_ts + INTERVAL 5 MINUTES
              AND event_type IN ('A01_ADMIT', 'A02_TRANSFER', 'A03_DISCHARGE')
        ), active_ids AS (
            SELECT DISTINCT event_id FROM eligible
            WHERE event_ts >= TIMESTAMP '{cutoff}'
        ), canonical AS (
            SELECT * FROM (
                SELECT eligible.*, ROW_NUMBER() OVER (
                    PARTITION BY event_id
                    ORDER BY _ingest_ts, _source_file, event_ts, patient_id, encounter_id,
                             event_type, department, bed_id
                ) AS identity_rank
                FROM eligible JOIN active_ids USING(event_id)
            ) WHERE identity_rank = 1
        )
        SELECT DISTINCT bed_id AS bed FROM (
            SELECT patient_id, encounter_id, bed_id, event_type, event_ts,
                   ROW_NUMBER() OVER (
                       PARTITION BY patient_id, encounter_id
                       ORDER BY event_ts DESC,
                                CASE event_type
                                    WHEN 'A03_DISCHARGE' THEN 3
                                    WHEN 'A02_TRANSFER' THEN 2
                                    WHEN 'A01_ADMIT' THEN 1
                                    ELSE 0
                                END DESC,
                                event_id DESC
                   ) AS rn
            FROM canonical
            WHERE event_ts >= TIMESTAMP '{cutoff}'
        ) WHERE rn = 1
          AND event_type != 'A03_DISCHARGE'
          AND bed_id IS NOT NULL
        """


def load_open_beds(now):
    """Read occupied beds, failing closed for an existing unreadable table."""
    cutoff = iso(now - timedelta(hours=48))
    candidates = [f"{catalog}.{schema}.bronze_adt",
                  f"{catalog}.{schema}.silver_adt"]
    # Legacy presentation fallback belongs only to the adopted project.
    if schema == "careflow360":
        candidates.append(f"{catalog}.careflow360_silver.adt")
    maximum = sum(count for _, count in BED_POOLS.values())
    for table_name in candidates:
        if not spark.catalog.tableExists(table_name):
            continue
        rows = spark.sql(open_beds_sql(table_name, cutoff)).limit(maximum + 1).collect()
        if len(rows) > maximum:
            raise RuntimeError("Occupied-bed evidence exceeds configured physical capacity.")
        return {row["bed"] for row in rows}
    # A clean installation has no ADT table yet.
    return set()


class BedAllocator:
    """Capacity-aware bed assignment for one generation run.

    Invariants:
      * At most one concurrently-admitted patient per bed WITHIN this run:
        a bed is handed out only for a [start, end) interval that does not
        overlap an interval already granted for that bed. end=None models
        an encounter that stays admitted (nothing is freed this run);
        transfer releases the ED bed and discharge releases the final bed.
      * Beds reported occupied by still-open encounters in the live
        pipeline (load_open_beds) are never reused by this run.
      * When a pool is exhausted the patient gets bed_id=None (realistic
        ED/departmental boarding under capacity pressure). The allocator
        never fabricates a bed shared by two admitted patients.
    """

    def __init__(self, pools, preoccupied=()):
        self._pools = pools
        self._taken = set(preoccupied)
        self._intervals = {}

    _NEVER = datetime.max.replace(tzinfo=timezone.utc)

    @classmethod
    def _overlaps(cls, a_start, a_end, b_start, b_end):
        # end=None means the encounter stays admitted: it never closes, so
        # treat it as open until datetime.max (comparable with tz-aware rows).
        a_end = cls._NEVER if a_end is None else a_end
        b_end = cls._NEVER if b_end is None else b_end
        return a_start < b_end and b_start < a_end

    def allocate(self, department, start, end):
        prefix, size = self._pools[department]
        for number in range(1, size + 1):
            bed = f"{prefix}-{number:03d}"
            if bed in self._taken:
                continue
            busy = self._intervals.get(bed)
            if busy is None:
                busy = self._intervals[bed] = []
            if not any(self._overlaps(start, end, s, e) for s, e in busy):
                busy.append((start, end))
                return bed
        return None


def iso(ts):
    return ts.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def write_jsonl(path, records):
    payload = "\n".join(json.dumps(record, separators=(",", ":")) for record in records) + "\n"
    payload_bytes = payload.encode("utf-8")
    if len(payload_bytes) >= MAX_BATCH_BYTES:
        raise ValueError(f"Batch exceeds recovery size limit: {path}")
    # Never overwrite Auto Loader landing files, including after interrupted replays.
    if not dbutils.fs.put(path, payload, False):
        raise IOError(f"Could not stage batch: {path}")
    return hashlib.sha256(payload_bytes).hexdigest()


def synthetic_triage(age):
    # Portfolio-only signal generation: these thresholds are not clinical guidance.
    severity = random.random()
    if severity < 0.06:
        acuity = 1
        hr = random.randint(120, 155)
        spo2 = random.randint(82, 91)
        sbp = random.randint(78, 95)
        rr = random.randint(26, 36)
        temp = round(random.uniform(38.0, 40.2), 1)
        gcs = random.randint(9, 13)
    elif severity < 0.20:
        acuity = 2
        hr = random.randint(105, 135)
        spo2 = random.randint(89, 95)
        sbp = random.randint(88, 110)
        rr = random.randint(22, 30)
        temp = round(random.uniform(37.4, 39.6), 1)
        gcs = random.randint(12, 15)
    elif severity < 0.52:
        acuity = 3
        hr = random.randint(85, 115)
        spo2 = random.randint(93, 98)
        sbp = random.randint(100, 145)
        rr = random.randint(16, 25)
        temp = round(random.uniform(36.4, 38.5), 1)
        gcs = random.randint(14, 15)
    elif severity < 0.82:
        acuity = 4
        hr = random.randint(68, 105)
        spo2 = random.randint(95, 100)
        sbp = random.randint(105, 150)
        rr = random.randint(14, 22)
        temp = round(random.uniform(36.2, 37.9), 1)
        gcs = 15
    else:
        acuity = 5
        hr = random.randint(60, 96)
        spo2 = random.randint(96, 100)
        sbp = random.randint(108, 145)
        rr = random.randint(12, 20)
        temp = round(random.uniform(36.3, 37.5), 1)
        gcs = 15
    return acuity, hr, spo2, sbp, rr, temp, gcs

# COMMAND ----------

def stage_batches():
    random.seed(int(hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:16], 16))
    now = datetime.now(timezone.utc).replace(microsecond=0)
    lookback_minutes = (num_batches - 1) * 10 + 480 + math.ceil(patients_per_batch * 7 / 60) + 2
    base_time = now - timedelta(minutes=lookback_minutes)
    batches = {name: {} for name in STREAMS}
    # An append run must never reuse an earlier patient identifier.
    patient_ids = [f"P{run_id}-{i:06d}" for i in range(1, num_patients + 1)]
    summary = {"triage": 0, "vitals": 0, "adt": 0, "chief_complaints": 0}

    # Capacity-aware allocator seeded with beds still occupied by open live
    # encounters. See BedAllocator for the uniqueness invariants.
    bed_allocator = BedAllocator(BED_POOLS, load_open_beds(now))

    for batch_idx in range(generated_batch_count):
        batch_patients = patient_ids[batch_idx * patients_per_batch : (batch_idx + 1) * patients_per_batch]

        triage_rows = []
        vital_rows = []
        adt_rows = []
        chief_rows = []

        batch_anchor = base_time + timedelta(minutes=batch_idx * 10)

        for j, patient_id in enumerate(batch_patients):
            encounter_id = f"E{patient_id[1:]}-{batch_idx:03d}"
            arrival = batch_anchor + timedelta(seconds=j * 7 + random.randint(0, 30))
            age = random.randint(1, 94)
            sex = random.choice(SEXES)
            acuity, hr, spo2, sbp, rr, temp, gcs = synthetic_triage(age)
            dbp = max(40, min(110, int(sbp * random.uniform(0.55, 0.72))))
            pain = random.randint(0, 10)
            arrival_mode = random.choices(ARRIVAL_MODES, weights=[58, 26, 7, 2, 7], k=1)[0]
            complaint = random.choice(FIRST_COMPLAINTS)

            triage_rows.append({
                "event_id": f"TRI-{run_id}-{patient_id}-{batch_idx:03d}",
                "patient_id": patient_id,
                "encounter_id": encounter_id,
                "event_ts": iso(arrival + timedelta(minutes=random.randint(1, 8))),
                "arrival_mode": arrival_mode,
                "arrival_hour": arrival.hour,
                "arrival_day": arrival.strftime("%A"),
                "age": age,
                "sex": sex,
                "systolic_bp": sbp,
                "diastolic_bp": dbp,
                "heart_rate": hr,
                "respiratory_rate": rr,
                "temperature_c": temp,
                "spo2": spo2,
                "gcs_total": gcs,
                "pain_score": pain,
                "num_prior_visits": max(0, int(random.expovariate(0.55)) - 1),
                "triage_acuity": acuity,
                "source": "careflow360_synthetic",
            })

            chief_rows.append({
                "event_id": f"CC-{run_id}-{patient_id}-{batch_idx:03d}",
                "patient_id": patient_id,
                "encounter_id": encounter_id,
                "event_ts": iso(arrival + timedelta(minutes=1)),
                "chief_complaint_raw": complaint,
                "source": "careflow360_synthetic",
            })

            initial_department = "Emergency"
            # Encounter closure rules: decide the full admit -> (transfer) ->
            # discharge timeline up front, so the capacity-aware allocator can
            # grant beds only for non-overlapping occupancy intervals — transfer
            # releases the ED bed, discharge releases the final bed. Most
            # encounters close inside the run window; the rest stay admitted,
            # which is the only way a later run sees occupied beds.
            transfer_department = None
            transfer_ts = None
            discharge_ts = None
            will_discharge = random.random() < 0.55
            if will_discharge:
                discharge_ts = arrival + timedelta(minutes=random.randint(220, 470))
            if random.random() < 0.62:
                if acuity <= 2:
                    transfer_department = random.choice(["ICU", "Telemetry", "Observation"])
                else:
                    transfer_department = random.choice(["Observation", "Medical", "Surgical"])
                transfer_ts = arrival + timedelta(minutes=random.randint(45, 180))
            ed_bed = bed_allocator.allocate(
                "Emergency", arrival,
                transfer_ts if transfer_ts is not None else discharge_ts,
            )
            transfer_bed = (
                bed_allocator.allocate(transfer_department, transfer_ts, discharge_ts)
                if transfer_department is not None
                else None
            )
            adt_rows.append({
                "event_id": f"ADT-A01-{run_id}-{patient_id}-{batch_idx:03d}",
                "patient_id": patient_id,
                "encounter_id": encounter_id,
                "event_ts": iso(arrival),
                "event_type": "A01_ADMIT",
                "department": initial_department,
                # None means ED boarding under capacity pressure, never a shared bed.
                "bed_id": ed_bed,
                "operation": "UPSERT",
                "source": "careflow360_synthetic",
            })

            if transfer_department is not None:
                adt_rows.append({
                    "event_id": f"ADT-A02-{run_id}-{patient_id}-{batch_idx:03d}",
                    "patient_id": patient_id,
                    "encounter_id": encounter_id,
                    "event_ts": iso(transfer_ts),
                    "event_type": "A02_TRANSFER",
                    "department": transfer_department,
                    # None means boarding in the target department without a bed.
                    "bed_id": transfer_bed,
                    "operation": "UPSERT",
                    "source": "careflow360_synthetic",
                })

            if will_discharge:
                adt_rows.append({
                    "event_id": f"ADT-A03-{run_id}-{patient_id}-{batch_idx:03d}",
                    "patient_id": patient_id,
                    "encounter_id": encounter_id,
                    "event_ts": iso(discharge_ts),
                    "event_type": "A03_DISCHARGE",
                    "department": transfer_department or initial_department,
                    "bed_id": None,
                    "operation": "UPSERT",
                    "source": "careflow360_synthetic",
                })

            vital_count = random.randint(3, 7)
            for v in range(vital_count):
                vital_ts = arrival + timedelta(minutes=15 * v + random.randint(0, 4))
                vital_rows.append({
                    "event_id": f"VIT-{run_id}-{patient_id}-{batch_idx:03d}-{v:02d}",
                    "patient_id": patient_id,
                    "encounter_id": encounter_id,
                    "event_ts": iso(vital_ts),
                    "heart_rate": max(35, min(190, hr + random.randint(-12, 12))),
                    "spo2": max(75, min(100, spo2 + random.randint(-2, 3))),
                    "systolic_bp": max(65, min(220, sbp + random.randint(-12, 15))),
                    "diastolic_bp": max(35, min(130, dbp + random.randint(-8, 10))),
                    "temperature_c": round(max(34.0, min(41.0, temp + random.uniform(-0.4, 0.5))), 1),
                    "respiratory_rate": max(7, min(45, rr + random.randint(-3, 4))),
                    "fall_detected": random.random() < 0.005,
                    "source": "careflow360_synthetic",
                })

        batch_name = f"batch_{run_id}_{batch_idx:04d}.json"
        # Stage OUTSIDE the event directories while generating; nothing is
        # visible to Auto Loader until every batch of every stream is complete.
        batches["triage"][batch_name] = write_jsonl(f"{staging_root}/triage/{batch_name}", triage_rows)
        batches["vitals"][batch_name] = write_jsonl(f"{staging_root}/vitals/{batch_name}", vital_rows)
        batches["adt"][batch_name] = write_jsonl(f"{staging_root}/adt/{batch_name}", adt_rows)
        batches["chief_complaints"][batch_name] = write_jsonl(f"{staging_root}/chief_complaints/{batch_name}", chief_rows)

        summary["triage"] += len(triage_rows)
        summary["vitals"] += len(vital_rows)
        summary["adt"] += len(adt_rows)
        summary["chief_complaints"] += len(chief_rows)

        print(f"Staged micro-batch {batch_idx + 1}/{generated_batch_count}: {batch_name}")
        if seconds_between_batches > 0 and batch_idx < generated_batch_count - 1:
            time.sleep(seconds_between_batches)
    return {
        "format_version": 1,
        "generated_at_utc": iso(now),
        "num_patients": num_patients,
        "num_batches": num_batches,
        "run_id": run_id,
        "seconds_between_batches": seconds_between_batches,
        "rows": summary,
        "batches": batches,
        "disclaimer": "Synthetic portfolio data. Not clinically validated.",
    }


def list_names(path):
    return {entry.name for entry in dbutils.fs.ls(path)}


def validate_manifest(manifest):
    if not isinstance(manifest, dict) or manifest.get("run_id") != run_id:
        raise ValueError(f"Invalid manifest identity for run {run_id}")
    patients = manifest.get("num_patients")
    counts = manifest.get("rows")
    if (type(patients) is not int or not 50 <= patients <= 2000
            or not isinstance(counts, dict) or counts.keys() != set(STREAMS)
            or any(type(value) is not int or value < patients for value in counts.values())
            or counts["triage"] != patients or counts["chief_complaints"] != patients
            or not patients <= counts["adt"] <= 3 * patients
            or not 3 * patients <= counts["vitals"] <= 7 * patients):
        raise ValueError(f"Invalid manifest row counts for run {run_id}")
    return patients


def parse_manifest_text(text):
    if not isinstance(text, str) or len(text.encode("utf-8")) >= 65536:
        raise ValueError("Manifest exceeds the reviewed byte budget")
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate manifest JSON key")
            result[key] = value
        return result
    def reject_constant(_):
        raise ValueError("Non-finite manifest value")

    def finite_float(raw):
        import math
        value = float(raw)
        if not math.isfinite(value):
            raise ValueError("Non-finite manifest value")
        return value

    return json.loads(text, object_pairs_hook=unique_pairs, parse_constant=reject_constant, parse_float=finite_float)


def read_manifest(path):
    manifest = parse_manifest_text(dbutils.fs.head(path, 65536))
    validate_manifest(manifest)
    manifest_inventory(manifest)
    return manifest


def manifest_inventory(manifest):
    if type(manifest.get("format_version")) is not int or manifest["format_version"] != 1:
        raise ValueError(f"Unsupported prepared manifest version for run {run_id}")
    batch_count = manifest.get("num_batches")
    batches = manifest.get("batches")
    if (type(batch_count) is not int or not 1 <= batch_count <= 50
            or not isinstance(batches, dict) or batches.keys() != set(STREAMS)):
        raise ValueError(f"Invalid prepared batch inventory for run {run_id}")
    generated = manifest.get("generated_at_utc")
    if not isinstance(generated, str) or not generated.endswith("Z"):
        raise ValueError("Invalid manifest UTC generation timestamp")
    try:
        stamp = datetime.fromisoformat(generated.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("Invalid manifest UTC generation timestamp") from error
    if stamp.utcoffset() != timedelta(0) or stamp > datetime.now(timezone.utc) + timedelta(minutes=5):
        raise ValueError("Invalid manifest UTC generation timestamp")
    delay = manifest.get("seconds_between_batches")
    if type(delay) not in (int, float) or not math.isfinite(delay) or not 0 <= delay <= 300:
        raise ValueError("Invalid manifest batch delay")
    per_batch = math.ceil(manifest["num_patients"] / batch_count)
    if delay * (math.ceil(manifest["num_patients"] / per_batch) - 1) > 300:
        raise ValueError("Manifest exceeds total waiting budget")
    expected = {
        f"batch_{run_id}_{index:04d}.json"
        for index in range(math.ceil(manifest["num_patients"] / per_batch))
    }
    for entries in batches.values():
        if (not isinstance(entries, dict) or entries.keys() != expected
                or any(not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                       for digest in entries.values())):
            raise ValueError(f"Invalid prepared batch names or digests for run {run_id}")

    return expected, batches


def publish_batches(manifest):
    expected, batches = manifest_inventory(manifest)
    # First inspect all streams. A damaged recovery must fail before publishing
    # any additional files. The exact pattern avoids treating a longer run ID
    # with this ID as a prefix as part of the same run.
    pending = []
    for stream in STREAMS:
        destination = f"{events_root}/{stream}"
        source = f"{staging_root}/{stream}"
        staged = list_names(source)
        published = {name for name in list_names(destination) if is_run_batch(name)}
        if staged - expected or published - expected or (staged | published) != expected:
            raise ValueError(f"Incomplete or unexpected {stream} inventory for run {run_id}")
        for name, digest in sorted(batches[stream].items()):
            path = f"{destination if name in published else source}/{name}"
            if hashlib.sha256(dbutils.fs.head(path, MAX_BATCH_BYTES).encode("utf-8")).hexdigest() != digest:
                raise ValueError(f"Batch digest mismatch for run {run_id}: {stream}/{name}")
            if name not in published:
                pending.append((f"{source}/{name}", f"{destination}/{name}"))
    for source, destination in pending:
        if not dbutils.fs.mv(source, destination):
            raise IOError(f"Could not publish batch: {destination}")
    # Verify durable destinations even on the first attempt: a successful
    # move acknowledgement alone cannot certify content or completeness.
    for stream in STREAMS:
        directory = f"{events_root}/{stream}"
        if {name for name in list_names(directory) if is_run_batch(name)} != expected:
            raise ValueError(f"Published {stream} inventory differs for run {run_id}")
        for name, digest in batches[stream].items():
            payload = dbutils.fs.head(f"{directory}/{name}", MAX_BATCH_BYTES)
            if hashlib.sha256(payload.encode("utf-8")).hexdigest() != digest:
                raise ValueError(f"Published batch digest mismatch for run {run_id}: {stream}/{name}")


def is_run_batch(name):
    return bool(re.fullmatch(rf"batch_{re.escape(run_id)}_[0-9]{{4}}[.]json", name))


def verify_committed_landing(manifest):
    expected, batches = manifest_inventory(manifest)
    for stream in STREAMS:
        directory = f"{events_root}/{stream}"
        if {name for name in list_names(directory) if is_run_batch(name)} != expected:
            raise ValueError(f"Committed {stream} inventory differs for run {run_id}")
        for name, digest in batches[stream].items():
            payload = dbutils.fs.head(f"{directory}/{name}", MAX_BATCH_BYTES)
            if hashlib.sha256(payload.encode("utf-8")).hexdigest() != digest:
                raise ValueError(f"Committed batch digest differs for run {run_id}: {stream}/{name}")


def inspect_staging(expected_batches, *, prepared=False):
    staged_names = list_names(staging_root)
    directories = {f"{stream}/" for stream in STREAMS}
    allowed_entries = directories | ({prepared_name} if prepared else set())
    if staged_names - allowed_entries:
        raise ValueError(f"Unrecognized staged entries for run {run_id}")
    entries = {}
    for stream in STREAMS:
        if f"{stream}/" not in staged_names:
            continue
        directory = f"{staging_root}/{stream}"
        names = list_names(directory)
        if names - set(expected_batches[stream]):
            raise ValueError(f"Unrecognized staged batches for run {run_id}: {stream}")
        entries[stream] = names
    return entries


def remove_staged_files(entries, *, prepared=False):
    # Delete only validated leaf files and empty directories. A concurrent
    # unexpected entry must never be included in a recursive removal.
    for stream, names in entries.items():
        directory = f"{staging_root}/{stream}"
        for name in sorted(names):
            if not dbutils.fs.rm(f"{directory}/{name}", False):
                return False
        if not dbutils.fs.rm(directory, False):
            return False
    if prepared and not dbutils.fs.rm(f"{staging_root}/{prepared_name}", False):
        return False
    return dbutils.fs.rm(staging_root, False)


def clean_committed_staging(manifest, *, landing_preverified=False):
    # Verify committed evidence even when staging is already gone.
    if not landing_preverified:
        verify_committed_landing(manifest)
    if "_staging/" not in list_names(base):
        return True
    if f"{run_id}/" not in list_names(staging_dir):
        return True
    if prepared_name not in list_names(staging_root):
        print(f"Staging for committed run {run_id} was preserved: no prepared marker")
        return False
    if read_manifest(f"{staging_root}/{prepared_name}") != manifest:
        raise ValueError(f"Prepared and committed manifests disagree for run {run_id}")
    entries = inspect_staging(manifest["batches"], prepared=True)
    for stream, names in entries.items():
        for name in sorted(names):
            payload = dbutils.fs.head(f"{staging_root}/{stream}/{name}", MAX_BATCH_BYTES)
            if hashlib.sha256(payload.encode("utf-8")).hexdigest() != manifest["batches"][stream][name]:
                raise ValueError(f"Staged batch digest differs for run {run_id}: {stream}/{name}")
    if not remove_staged_files(entries, prepared=True):
        print(f"Verified committed staging could not be deleted for run {run_id}")
        return False
    return True


def pending_landing_files(stream, managed_prefix=None):
    folder = f"{events_root}/{stream}"
    bronze = f"`{catalog}`.`{schema}`.`bronze_{stream}`"
    if not spark.catalog.tableExists(f"{catalog}.{schema}.bronze_{stream}"):
        directories = [folder]
        visited = set()
        pending = 0
        while directories:
            directory = directories.pop()
            if directory in visited or len(visited) >= 1000:
                raise RuntimeError("Landing directory traversal exceeds its reviewed budget")
            visited.add(directory)
            for entry in dbutils.fs.ls(directory):
                if entry.name.endswith("/"):
                    child = entry.name[:-1]
                    if not child or child in (".", "..") or "/" in child:
                        raise RuntimeError("Unsafe nested landing directory")
                    if len(directories) >= 1000:
                        raise RuntimeError("Landing directory traversal exceeds its reviewed budget")
                    directories.append(f"{directory}/{child}")
                else:
                    pending += 1
                    if pending > max_files_per_stream_update:
                        return pending
        return pending
    # Existing managed checkpoints may omit historical commit acknowledgements.
    # An observed Bronze source path also proves that file was accepted.
    # Anchor to the actual volume root after the optional filesystem scheme.
    # Keep the full relative path when a nested directory repeats events/<stream>.
    marker = f"^(?:(?:dbfs|file):/*)?{folder}/(.+)$"
    result = spark.sql(f"""
        WITH visible AS (
          SELECT regexp_extract(path, '{marker}', 1) AS relative_path
          FROM read_files('{folder}/', format => 'binaryFile')
        ), observed AS (
          SELECT DISTINCT regexp_extract(_source_file, '{marker}', 1) AS relative_path
          FROM {bronze}
          WHERE _source_file IS NOT NULL
        ), committed AS (
          SELECT DISTINCT CASE WHEN startswith(path, :physical_prefix)
                         THEN substr(path, length(:physical_prefix) + 1)
                         ELSE regexp_extract(path, '{marker}', 1) END AS relative_path
          FROM cloud_files_state(TABLE({bronze}))
          WHERE commit_time <= current_timestamp() AND ingestion_state = 'INGESTED'
        ), consumed AS (
          SELECT relative_path FROM observed WHERE relative_path <> ''
          UNION
          SELECT relative_path FROM committed WHERE relative_path <> ''
        )
        SELECT count(*) AS pending FROM visible LEFT ANTI JOIN consumed USING(relative_path)
    """, args={"physical_prefix": f"{managed_prefix}/events/{stream}/" if managed_prefix else None}).first()
    if result is None or type(result["pending"]) is not int or result["pending"] < 0:
        raise RuntimeError("Invalid landing backlog count")
    return result["pending"]


def enforce_update_budget(batches):
    # If the optional metadata read is unavailable, only exact logical
    # receipts and observed Bronze paths can reduce the pending file count.
    try:
        from careflow_support.landing import managed_root
        managed_prefix = managed_root(catalog, schema, volume)
    except Exception:
        managed_prefix = None
        print("Physical volume identity unavailable. Using logical landing evidence only.")
    for stream in STREAMS:
        folder = f"{events_root}/{stream}"
        dbutils.fs.mkdirs(folder)
        present = list_names(folder)
        planned = len(batches[stream].keys() - present)
        pending = pending_landing_files(stream, managed_prefix)
        if pending + planned > max_files_per_stream_update:
            raise RuntimeError(
                f"CareFlow file budget exceeded for {stream}: "
                f"{pending} pending + {planned} planned > {max_files_per_stream_update}. "
                "Inspect landing and checkpoint inventory before resuming."
            )
        print(f"CareFlow landing budget {stream}: pending={pending}, planned={planned}")


def replay():
    committed = list_names(manifest_dir)
    if f"{run_id}.json" in committed:
        # The immutable marker commits the event files. A task-value failure
        # after commit can be repaired without generating or publishing again.
        manifest = read_manifest(f"{manifest_dir}/{run_id}.json")
        clean_committed_staging(manifest)
        enforce_update_budget({stream: {} for stream in STREAMS})
        return manifest

    dbutils.fs.mkdirs(staging_dir)
    for entry in dbutils.fs.ls(staging_dir):
        other_run = entry.name.rstrip("/")
        if (entry.name.endswith("/") and other_run != run_id
                and f"{other_run}.json" not in committed
                and prepared_name in list_names(f"{staging_dir}/{other_run}")):
            raise ValueError(f"Prepared run {other_run!r} must be repaired before starting another replay")
    dbutils.fs.mkdirs(staging_root)
    resume = prepared_name in list_names(staging_root)
    for stream in STREAMS:
        dbutils.fs.mkdirs(f"{events_root}/{stream}")
        if not resume and any(is_run_batch(name) for name in list_names(f"{events_root}/{stream}")):
            raise ValueError(f"Partial run {run_id!r} has {stream} files without a prepared manifest")
    if resume:
        manifest = read_manifest(f"{staging_root}/{prepared_name}")
        _, inventory = manifest_inventory(manifest)
        enforce_update_budget(inventory)
    else:
        names = {f"batch_{run_id}_{index:04d}.json": None for index in range(generated_batch_count)}
        enforce_update_budget({stream: names for stream in STREAMS})
        # Unprepared staging can have a different prior batch count. Only
        # generator-owned staging filenames are eligible for removal.
        allowed = {f"batch_{run_id}_{index:04d}.json" for index in range(50)}
        entries = inspect_staging({stream: allowed for stream in STREAMS})
        if not remove_staged_files(entries):
            raise IOError(f"Could not clear unprepared staging for run {run_id}")
        dbutils.fs.mkdirs(staging_root)
        for stream in STREAMS:
            dbutils.fs.mkdirs(f"{staging_root}/{stream}")
        manifest = stage_batches()
        validate_manifest(manifest)
        manifest_content = json.dumps(manifest, separators=(",", ":"))
        if not dbutils.fs.put(f"{staging_root}/{prepared_name}", manifest_content, False):
            raise IOError(f"Could not prepare manifest for run {run_id}")
    publish_batches(manifest)
    manifest_content = json.dumps(manifest, separators=(",", ":"))
    if not dbutils.fs.put(f"{manifest_dir}/{run_id}.json", manifest_content, False):
        raise IOError(f"Could not commit manifest for run {run_id}")
    clean_committed_staging(manifest, landing_preverified=True)
    if not dbutils.fs.put(f"{base}/source_manifest.json", manifest_content, True):
        print(f"Could not update the advisory latest manifest for run {run_id}")
    return manifest


if cleanup_only:
    committed_manifest = read_manifest(f"{manifest_dir}/{run_id}.json")
    if not clean_committed_staging(committed_manifest):
        raise IOError(f"Committed staging was preserved for run {run_id}")
    print(f"Verified committed landing and cleared eligible staging for run {run_id}")
else:
    manifest = replay()
    dbutils.jobs.taskValues.set(key="run_id", value=run_id)
    dbutils.jobs.taskValues.set(key="num_patients", value=manifest["num_patients"])
    print(f"Committed synthetic run {run_id}: {manifest['num_patients']} patients")
