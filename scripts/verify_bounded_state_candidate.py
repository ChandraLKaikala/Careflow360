"""Compare a completed isolated CareFlow state candidate with live outputs.

Run with an existing SQL warehouse and an authenticated Databricks CLI. The
script reads schemas, source versions and aggregate row differences only.
"""

import argparse
import hashlib
import math
import json
import os
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic, sleep


STREAMS = ("adt", "triage", "vitals", "chief_complaints")
BOUND_JOB_ID = "484367296292508"
LEGACY_PIPELINE_ID = "dde7c33b-8715-4666-8f6b-ad2af0848966"
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
OUTPUTS = (
    *(f"silver_{stream}" for stream in STREAMS),
    "silver_triage_quarantine",
    "silver_event_rejections",
    "gold_patient_360",
    "gold_hospital_command_center",
    "gold_department_hourly",
    "gold_live_alerts",
    "gold_triage_training",
)


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise argparse.ArgumentTypeError(f"Invalid catalog or schema identifier: {value!r}")
    return value


def validate_pipeline_routing(spec, catalog, schema, profile, bronze_source_schema):
    """Bind pipeline defaults and the effective Spark-conf source expressions."""
    configuration = spec.get("configuration", {}) if isinstance(spec, dict) else None
    if (not isinstance(configuration, dict) or spec.get("catalog") != catalog or spec.get("schema") != schema
            or configuration.get("careflow.catalog", "workspace") != catalog
            or configuration.get("careflow.schema", "careflow360") != schema
            or configuration.get("careflow.streaming_state_profile", "legacy") != profile
            or configuration.get("careflow.bronze_source_schema", "") != bronze_source_schema):
        raise ValueError("Effective pipeline source/target/profile routing differs from the reviewed namespace")
    return configuration


def column(name):
    return "`" + name.replace("`", "``") + "`"


def evidence_json(contents):
    """Use identical numeric and key semantics for receipt and CLI evidence."""
    def finite_float(text):
        value = float(text)
        if not math.isfinite(value):
            raise ValueError("Non-finite number in verification receipt")
        return value

    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate key in verification receipt")
            result[key] = value
        return result

    def reject_constant(_):
        raise ValueError("Non-finite number in verification receipt")

    return json.loads(contents, object_pairs_hook=unique_pairs, parse_constant=reject_constant,
                      parse_float=finite_float)


def read_receipt(path, *, max_bytes=65536):
    """Use the same bounded, duplicate-key-rejecting reader in both tools."""
    if type(max_bytes) is not int or not 0 < max_bytes <= 1048576:
        raise ValueError("Invalid evidence file size limit")
    with path.open("rb") as source:
        contents = source.read(max_bytes + 1)
    if len(contents) > max_bytes:
        raise ValueError(f"Verification receipt exceeds {max_bytes // 1024} KiB")
    return evidence_json(contents)


def idle_history(page):
    return (isinstance(page, dict) and page.get("runs", []) == []
            and page.get("has_more", False) is False
            and page.get("next_page_token") in (None, ""))


def latest_completed_update(cli, pipeline_id):
    """Read an idle pipeline and its latest completed incremental update."""
    pipeline = cli("pipelines", "get", pipeline_id)
    if (not isinstance(pipeline, dict) or pipeline.get("pipeline_id") != pipeline_id
            or pipeline.get("state") != "IDLE" or not isinstance(pipeline.get("spec"), dict)
            or pipeline["spec"].get("continuous") is not False
            or pipeline["spec"].get("serverless") is not True):
        raise ValueError("Pipeline readback must confirm the expected idle triggered pipeline")
    response = cli("pipelines", "list-updates", pipeline_id, "--max-results", "1")
    updates = response.get("updates") if isinstance(response, dict) else None
    if (not isinstance(updates, list) or len(updates) != 1 or not isinstance(updates[0], dict)
            or updates[0].get("pipeline_id") != pipeline_id
            or updates[0].get("state") != "COMPLETED" or updates[0].get("full_refresh") is not False
            or not isinstance(updates[0].get("update_id"), str) or not UUID.fullmatch(updates[0]["update_id"])
            or updates[0].get("validate_only", False) is not False
            or updates[0].get("test_only", False) is not False
            or updates[0].get("mode") not in (None, "DEFAULT")
            or any(updates[0].get(key, []) != [] for key in
                   ("full_refresh_selection", "reset_checkpoint_selection", "refresh_flow_selection"))):
        raise ValueError("Pipeline latest update must be completed and incremental")
    return pipeline["spec"], updates[0]["update_id"]


def table_identity(table, expected_name):
    """A recreated table at version zero is not the same retained input."""
    if (not isinstance(table, dict) or table.get("full_name") != expected_name
            or not isinstance(table.get("table_id"), str)
            or not UUID.fullmatch(table["table_id"])
            or str(table.get("data_source_format", "")).upper() != "DELTA"):
        raise ValueError("Missing or invalid physical Bronze table identity")
    return table["table_id"]


def canonical_digest(value):
    """Integrity checksum, not a signature or proof of native execution."""
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def column_contract(table):
    columns = table.get("columns") if isinstance(table, dict) else None
    if not isinstance(columns, list) or not columns:
        raise ValueError("Missing output column evidence")
    result = []
    for item in columns:
        if not isinstance(item, dict):
            raise ValueError("Invalid output column evidence")
        name, kind = item.get("name"), item.get("type_text") or item.get("type_name")
        if not isinstance(name, str) or not name or not isinstance(kind, str) or not kind:
            raise ValueError("Invalid output column evidence")
        result.append([name, kind])
    if len({name.casefold() for name, _ in result}) != len(result):
        raise ValueError("Ambiguous output column evidence")
    return result


def output_contract(reference):
    """The compared relations, including the canonical history consumer."""
    catalog = identifier(reference["catalog"])
    result = {}
    for schema, pipeline in ((reference["live_schema"], LEGACY_PIPELINE_ID),
                             (reference["candidate_schema"], reference["candidate_pipeline_id"])):
        for name in OUTPUTS:
            kind = "STREAMING_TABLE" if name in {f"silver_{stream}" for stream in STREAMS} else "MATERIALIZED_VIEW"
            result[f"{catalog}.{identifier(schema)}.{name}"] = (kind, pipeline)
    result[f"{catalog}.{identifier(reference['candidate_schema'])}.silver_patient_location_history"] = (
        "STREAMING_TABLE", reference["candidate_pipeline_id"])
    result[f"{catalog}.{identifier(reference['live_silver_schema'])}.patient_location_history"] = ("VIEW", None)
    return result


def output_snapshot(cli, query, reference):
    """Read output identities and stream versions without MV time travel.

    UC streaming tables admit DML outside a pipeline update. Materialized views
    do not: bind their owning pipeline plus the existing update/spec fences.
    """
    result = {}
    for name, (kind, pipeline) in output_contract(reference).items():
        table = cli("tables", "get", name)
        if (not isinstance(table, dict) or table.get("full_name") != name
                or table.get("table_type") != kind or not isinstance(table.get("table_id"), str)
                or not UUID.fullmatch(table["table_id"])):
            raise ValueError("Missing or replaced output relation identity/type")
        item = {"table_id": table["table_id"], "table_type": kind,
                "schema_sha256": canonical_digest(column_contract(table))}
        if kind == "VIEW":
            definition = table.get("view_definition")
            if not isinstance(definition, str) or not definition.strip():
                raise ValueError("Missing canonical history definition")
            item["definition_sha256"] = canonical_digest(definition)
        else:
            if table.get("pipeline_id") != pipeline:
                raise ValueError("Output is not owned by the verified pipeline")
            item["pipeline_id"] = pipeline
            if kind == "STREAMING_TABLE":
                if str(table.get("data_source_format", "")).upper() != "DELTA":
                    raise ValueError("Streaming output is not a Delta table")
                rows = query(f"DESCRIBE HISTORY {name} LIMIT 1")
                if len(rows) != 1 or not rows[0]:
                    raise ValueError("Missing streaming output version")
                item["version"] = checked_counts([rows[0][0]], ("version",))["version"]
        result[name] = item
    return result


def validate_output_snapshots(receipt):
    snapshots, expected = receipt.get("output_snapshots"), output_contract(receipt)
    if not isinstance(snapshots, dict) or set(snapshots) != set(expected):
        raise ValueError("Incomplete compared-output snapshot evidence; regenerate verification receipts")
    identities = list(receipt["source_table_ids"].values())
    for name, (kind, pipeline) in expected.items():
        item = snapshots[name]
        keys = {"table_id", "table_type", "schema_sha256"}
        keys |= {"definition_sha256"} if kind == "VIEW" else {"pipeline_id"}
        if kind == "STREAMING_TABLE":
            keys.add("version")
        if (not isinstance(item, dict) or set(item) != keys or item.get("table_type") != kind
                or not isinstance(item.get("table_id"), str) or not UUID.fullmatch(item["table_id"])
                or not isinstance(item.get("schema_sha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", item["schema_sha256"])):
            raise ValueError("Invalid compared-output identity or schema evidence")
        identities.append(item["table_id"])
        if kind == "VIEW":
            if (not isinstance(item.get("definition_sha256"), str)
                    or not re.fullmatch(r"[0-9a-f]{64}", item["definition_sha256"])):
                raise ValueError("Invalid canonical history definition evidence")
        elif item.get("pipeline_id") != pipeline:
            raise ValueError("Compared output belongs to a different pipeline")
        if kind == "STREAMING_TABLE" and (type(item.get("version")) is not int or item["version"] < 0):
            raise ValueError("Invalid streaming output version evidence")
    if len(set(identities)) != len(identities):
        raise ValueError("Aliased source/output object identities")


def reviewed_source_manifest():
    """Identify local reviewed bytes; this does not authenticate deployed code."""
    root = Path(__file__).resolve().parents[1]
    paths = ("scripts/verify_bounded_state_candidate.py", "scripts/prepare_bounded_state_cutover.py",
             "scripts/bounded_state_lifecycle.py", "scripts/run_bounded_state_acceptance.py",
             "scripts/prepare_bounded_state_lifecycle.py", "src/pipelines/02_silver.py",
             "src/pipelines/03_gold.py", "src/notebooks/03_create_views.py")
    return [{"path": path, "sha256": hashlib.sha256((root / path).read_bytes()).hexdigest()} for path in paths]


def event_identity_query(table, fields):
    """Compare persistent identities across all retained Bronze, beyond state TTL."""
    if not isinstance(table, str) or len(table.split(".")) not in (1, 3):
        raise ValueError("Use a validated table or fully qualified Bronze identifier")
    for part in table.split("."):
        identifier(part)
    if not isinstance(fields, (list, tuple, dict)) or "event_id" not in fields:
        raise ValueError("Bronze event identity is required")
    if any(not isinstance(field, str) or not field for field in fields):
        raise ValueError("Invalid Bronze payload column")
    payload = ", ".join(column(field) for field in fields if field not in {"_source_file", "_ingest_ts"})
    return f"""
        SELECT count_if(occurrences > 1), count_if(payloads > 1)
        FROM (SELECT event_id, count(*) AS occurrences, count(DISTINCT struct({payload})) AS payloads
              FROM {table} GROUP BY event_id)
    """


def cdc_integrity_query(adt, history):
    """Reconstruct full v2 sequence keys, including equal-time transitions."""
    for table in (adt, history):
        parts = table.split(".")
        if len(parts) not in (1, 3):
            raise ValueError("Invalid ADT or location history table")
        for part in parts:
            identifier(part)
    return f"""
        WITH eligible AS (
          SELECT patient_id, encounter_id, event_id,
                 named_struct('event_ts', event_ts, 'adt_precedence',
                     CASE event_type WHEN 'A01_ADMIT' THEN 1 WHEN 'A02_TRANSFER' THEN 2
                                     WHEN 'A03_DISCHARGE' THEN 3 END,
                     'event_id', event_id) AS start_key
          FROM {adt}
          WHERE event_type IN ('A01_ADMIT','A02_TRANSFER','A03_DISCHARGE')
            AND event_ts IS NOT NULL AND _ingest_ts IS NOT NULL
            AND event_ts <= _ingest_ts + INTERVAL 5 MINUTES
            AND length(trim(patient_id)) > 0 AND length(trim(encounter_id)) > 0
            AND length(trim(event_id)) > 0
        ), expected AS (
          SELECT patient_id, encounter_id, event_id, start_key,
                 lead(start_key) OVER (PARTITION BY patient_id, encounter_id ORDER BY start_key) AS end_key
          FROM eligible
        ), missing AS (
          SELECT * FROM expected
          EXCEPT ALL
          SELECT patient_id, encounter_id, event_id, __START_AT, __END_AT FROM {history}
        )
        SELECT count(*), count(DISTINCT event_id), (SELECT count(*) FROM missing) FROM eligible
    """


def read_query(cli, warehouse_id, statement, *, clock=monotonic, pause=sleep, timeout=60):
    """Bound a read-only verification statement and cancel when polling fails."""
    endpoint = "/api/2.0/sql/statements"
    if type(timeout) not in (int, float) or not 0 < timeout <= 300:
        raise ValueError("Invalid verification polling budget")
    deadline = clock() + timeout
    response = cli("api", "post", endpoint, payload={
        "warehouse_id": warehouse_id,
        "statement": statement,
        "row_limit": 100, "byte_limit": 1000000,
        "wait_timeout": "15s",
        "on_wait_timeout": "CONTINUE",
    })
    statement_id = response.get("statement_id") if isinstance(response, dict) else None
    if not isinstance(statement_id, str) or not UUID.fullmatch(statement_id):
        raise RuntimeError("Invalid verification statement identity")
    terminal = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
    known = terminal | {"PENDING", "RUNNING"}
    state = None
    try:
        while True:
            status = response.get("status") if isinstance(response, dict) else None
            reported_state = status.get("state") if isinstance(status, dict) else None
            if not isinstance(reported_state, str) or reported_state not in known:
                raise RuntimeError("Invalid verification statement status")
            if response.get("statement_id") != statement_id:
                raise RuntimeError("Verification statement identity changed")
            state = reported_state
            if state in terminal:
                break
            if clock() >= deadline:
                raise TimeoutError("Read-only verification statement exceeded its polling budget")
            pause(min(2, max(0, deadline - clock())))
            if clock() >= deadline:
                raise TimeoutError("Read-only verification statement exceeded its polling budget")
            response = cli("api", "get", f"{endpoint}/{statement_id}")
        if clock() > deadline:
            raise TimeoutError("Read-only verification statement exceeded its polling budget")
        if state != "SUCCEEDED":
            raise RuntimeError("Read-only verification statement did not succeed")
        result = response.get("result")
        manifest = response.get("manifest")
        if not isinstance(result, dict):
            raise RuntimeError("Missing inline verification result")
        if not isinstance(manifest, dict):
            raise RuntimeError("Incomplete migration verification result")
        rows = result.get("data_array", [])
        if not isinstance(rows, list) or any(not isinstance(row, list) for row in rows):
            raise RuntimeError("Incomplete migration verification result")
        width = len(rows[0]) if rows else 0
        if (manifest.get("format", "JSON_ARRAY") != "JSON_ARRAY" or len(rows) > 100
                or any(not row or len(row) != width or any(
                    cell is not None and not isinstance(cell, str) for cell in row) for row in rows)):
            raise RuntimeError("Incomplete migration verification result")
        if "schema" in manifest:
            schema = manifest["schema"]
            size = schema.get("column_count") if isinstance(schema, dict) else None
            if type(size) is not int or size < 0 or (rows and size != width):
                raise RuntimeError("Incomplete migration verification schema")
            if "columns" in schema:
                columns = schema["columns"]
                if (not isinstance(columns, list) or len(columns) != size or any(
                        not isinstance(col, dict) or ("position" in col and (
                            type(col["position"]) is not int or col["position"] != i))
                        for i, col in enumerate(columns))):
                    raise RuntimeError("Incomplete migration verification columns")
        expected = {"chunk_index": 0, "row_offset": 0, "row_count": len(rows)}
        chunks = manifest.get("chunks")
        if (manifest.get("truncated") is not False
                or type(manifest.get("total_row_count")) is not int
                or manifest["total_row_count"] != len(rows)
                or type(manifest.get("total_chunk_count")) is not int
                or manifest["total_chunk_count"] != int(bool(rows))
                or any(key in result and (type(result[key]) is not int or result[key] != value)
                       for key, value in expected.items())
                or any(result.get(key) is not None for key in
                       ("next_chunk_index", "next_chunk_internal_link", "external_links"))):
            raise RuntimeError("Incomplete migration verification result")
        if chunks is not None and (not isinstance(chunks, list) or len(chunks) != int(bool(rows))
                or any(not isinstance(chunk, dict) or any(type(chunk.get(key)) is not int or chunk[key] != value
                                                         for key, value in expected.items()) for chunk in chunks)):
            raise RuntimeError("Incomplete migration verification result")
        return rows
    except Exception:
        if state not in terminal:
            try:
                cli("api", "post", f"{endpoint}/{statement_id}/cancel", payload={})
            except Exception:
                pass  # Preserve the original failure; never launch a replacement query.
        raise


def checked_counts(values, names):
    if len(values) != len(names) or len(set(names)) != len(names):
        raise RuntimeError("Unexpected verification count shape")
    result = {}
    for name, value in zip(names, values):
        if type(value) is int and 0 <= value < 2**63:
            result[name] = value
        elif type(value) is str and re.fullmatch(r"[0-9]{1,19}", value) and int(value) < 2**63:
            result[name] = int(value)
        else:
            raise RuntimeError("Invalid verification count")
    return result


def validate_receipt(receipt, *, now=None):
    """Require complete, recent, successful evidence before preparing a cutover."""
    if (not isinstance(receipt, dict) or type(receipt.get("format_version")) is not int
            or receipt["format_version"] != 4 or receipt.get("verification_status") != "PASS"):
        raise ValueError("Unsupported bounded-state verification receipt")
    now = now or datetime.now(timezone.utc)
    try:
        observed = datetime.fromisoformat(receipt["verified_at"])
        age = (now - observed).total_seconds()
    except (KeyError, TypeError, ValueError):
        raise ValueError("Missing or invalid verification timestamp") from None
    if not 0 <= age <= 3600:
        raise ValueError("Verification receipt must be from the last hour")
    for key in ("catalog", "live_schema", "live_silver_schema", "candidate_schema"):
        identifier(receipt.get(key, ""))
    if (not receipt["candidate_schema"].endswith("_state_v2")
            or receipt["candidate_schema"].casefold() in
            {receipt["live_schema"].casefold(), receipt["live_silver_schema"].casefold()}):
        raise ValueError("Verification receipt is not for an isolated candidate")
    for key in ("candidate_pipeline_id", "candidate_update_id", "legacy_update_id"):
        if not isinstance(receipt.get(key), str) or not UUID.fullmatch(receipt[key]):
            raise ValueError("Invalid pipeline or update identity in verification receipt")
    if (receipt.get("legacy_pipeline_id") != LEGACY_PIPELINE_ID
            or receipt["candidate_pipeline_id"] == LEGACY_PIPELINE_ID
            or receipt["candidate_update_id"] == receipt["legacy_update_id"]):
        raise ValueError("Candidate and legacy pipeline and update identities must remain distinct")
    table_ids = receipt.get("source_table_ids")
    if (not isinstance(table_ids, dict) or set(table_ids) != set(STREAMS)
            or any(not isinstance(value, str) or not UUID.fullmatch(value) for value in table_ids.values())
            or len(set(table_ids.values())) != len(STREAMS)):
        raise ValueError("Incomplete or aliased physical Bronze table identity evidence")
    validate_output_snapshots(receipt)
    specifications = receipt.get("pipeline_spec_sha256")
    if (not isinstance(specifications, dict) or set(specifications) != {"legacy", "candidate"}
            or any(not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value)
                   for value in specifications.values())):
        raise ValueError("Missing pipeline specification digests")
    if receipt.get("reviewed_source_sha256") != reviewed_source_manifest():
        raise ValueError("Verification receipt does not match the current reviewed local source")
    versions = receipt.get("source_versions")
    if (not isinstance(versions, dict) or set(versions) != set(STREAMS)
            or any(type(value) is not int or value < 0 for value in versions.values())):
        raise ValueError("Incomplete Bronze version evidence")
    event_ids = receipt.get("event_ids")
    if not isinstance(event_ids, dict) or set(event_ids) != set(STREAMS):
        raise ValueError("Incomplete event identity evidence")
    for row in event_ids.values():
        if (not isinstance(row, dict) or set(row) != {"repeated", "conflicting"}
                or any(type(v) is not int or v < 0 for v in row.values())
                or row["conflicting"] != 0):
            raise ValueError("Conflicting or invalid event identity evidence")
    outputs = receipt.get("outputs")
    if not isinstance(outputs, dict) or set(outputs) != {*OUTPUTS, "normalized_cdc"}:
        raise ValueError("Incomplete Silver or Gold parity evidence")
    for row in outputs.values():
        if (not isinstance(row, dict) or set(row) != {"live", "candidate", "live_only", "candidate_only"}
                or any(type(v) is not int or v < 0 for v in row.values())
                or row["live"] != row["candidate"] or row["live_only"] or row["candidate_only"]):
            raise ValueError("A published output does not have verified parity")
    if outputs["silver_triage"]["live"] == 0 or outputs["gold_patient_360"]["live"] == 0:
        raise ValueError("Empty historical inputs cannot certify this state migration")
    cdc = receipt.get("cdc_integrity")
    # Equal totals plus EXCEPT ALL coverage prove both directions. A null,
    # duplicate or ineligible ADT identity cannot count as a distinct event.
    if (not isinstance(cdc, dict) or set(cdc) != {"eligible", "distinct_events", "missing_intervals"}
            or any(type(v) is not int for v in cdc.values())
            or cdc["eligible"] <= 0 or cdc["missing_intervals"] != 0
            or cdc["eligible"] != cdc["distinct_events"]
            or cdc["eligible"] != outputs["silver_adt"]["candidate"]
            or cdc["eligible"] != outputs["normalized_cdc"]["candidate"]):
        raise ValueError("CDC history must cover every distinct eligible ADT event and full sequence interval")
    return receipt


def validate_repeat(first, second, *, now=None):
    """Two separate updates must match the same retained Bronze snapshots."""
    validate_receipt(first, now=now)
    validate_receipt(second, now=now)
    identities = ("catalog", "live_schema", "live_silver_schema", "candidate_schema",
                  "candidate_pipeline_id", "legacy_pipeline_id", "legacy_update_id",
                  "source_versions", "source_table_ids", "pipeline_spec_sha256", "reviewed_source_sha256",
                  "event_ids", "outputs", "cdc_integrity")
    if any(first[key] != second[key] for key in identities):
        raise ValueError("Repeat verification changed sources, candidate identity, or results")
    candidate_prefix = f"{first['catalog']}.{first['candidate_schema']}."
    for name, prior in first["output_snapshots"].items():
        current = second["output_snapshots"][name]
        if name.startswith(candidate_prefix) and prior["table_type"] == "STREAMING_TABLE":
            # An identical-data second update can legitimately append a Delta
            # transaction. Its identity/schema must remain fixed and version
            # must not regress. All legacy output snapshots stay unchanged.
            if (current["version"] < prior["version"]
                    or {key: value for key, value in prior.items() if key != "version"}
                    != {key: value for key, value in current.items() if key != "version"}):
                raise ValueError("Repeat verification changed or rewound candidate output identity/schema")
        elif prior != current:
            raise ValueError("Repeat verification changed a frozen output snapshot")
    if first["candidate_update_id"] == second["candidate_update_id"]:
        raise ValueError("Repeat verification requires two distinct completed incremental updates")
    if datetime.fromisoformat(first["verified_at"]) >= datetime.fromisoformat(second["verified_at"]):
        raise ValueError("Repeat verification receipts are not in chronological order")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", default="databricks")
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--catalog", type=identifier, default="workspace")
    parser.add_argument("--live-schema", type=identifier, default="careflow360")
    parser.add_argument("--live-silver-schema", type=identifier, default="careflow360_silver")
    parser.add_argument("--candidate-schema", type=identifier, required=True)
    parser.add_argument("--candidate-pipeline-id", required=True)
    parser.add_argument("--output", type=Path, help="Write a verification receipt to a new JSON file")
    parser.add_argument("--previous-verification", type=Path,
                        help="Compare against the receipt from the first incremental update")
    args = parser.parse_args()
    if (not args.candidate_schema.endswith("_state_v2")
            or args.candidate_schema.casefold() in {args.live_schema.casefold(), args.live_silver_schema.casefold()}):
        parser.error("Use a distinct isolated candidate schema ending in _state_v2")
    if (not UUID.fullmatch(args.candidate_pipeline_id)
            or args.candidate_pipeline_id == LEGACY_PIPELINE_ID):
        parser.error("Use a valid isolated pipeline identity distinct from the existing legacy pipeline")

    def cli(*command, payload=None):
        invocation = [args.cli, *command, "-o", "json"]
        options = {"input": json.dumps(payload)} if payload is not None else {}
        if payload is not None:
            invocation.extend(["--json", "@-"])
        try:
            return evidence_json(subprocess.run(
                invocation, text=True, capture_output=True, check=True, timeout=45, **options
            ).stdout)
        except (OSError, ValueError, subprocess.SubprocessError):
            raise RuntimeError("Databricks CLI verification request failed") from None

    def query(statement):
        return read_query(cli, args.warehouse_id, statement)

    live = f"{args.catalog}.{args.live_schema}"
    candidate = f"{args.catalog}.{args.candidate_schema}"
    cdc_view = f"{args.catalog}.{args.live_silver_schema}.patient_location_history"
    def pipeline_snapshots():
        legacy_spec, legacy_update = latest_completed_update(cli, LEGACY_PIPELINE_ID)
        validate_pipeline_routing(legacy_spec, args.catalog, args.live_schema, "legacy", "")
        candidate_spec, candidate_update = latest_completed_update(cli, args.candidate_pipeline_id)
        validate_pipeline_routing(candidate_spec, args.catalog, args.candidate_schema, "isolated_v2", args.live_schema)
        return {
            "legacy_update_id": legacy_update, "candidate_update_id": candidate_update,
            "pipeline_spec_sha256": {"legacy": canonical_digest(legacy_spec),
                                     "candidate": canonical_digest(candidate_spec)},
        }

    def source_snapshot():
        versions, identities = {}, {}
        for stream in STREAMS:
            name = f"{live}.bronze_{stream}"
            identities[stream] = table_identity(cli("tables", "get", name), name)
            rows = query(f"DESCRIBE HISTORY {name} LIMIT 1")
            if len(rows) != 1 or not rows[0]:
                raise RuntimeError("Missing Bronze version evidence")
            versions[stream] = checked_counts([rows[0][0]], ("version",))["version"]
        return {"source_versions": versions, "source_table_ids": identities}

    def columns(table):
        return dict(column_contract(cli("tables", "get", table)))

    def counts(first, second):
        result, = query(f"""
            SELECT (SELECT count(*) FROM ({first})), (SELECT count(*) FROM ({second})),
                   (SELECT count(*) FROM ({first} EXCEPT ALL {second})),
                   (SELECT count(*) FROM ({second} EXCEPT ALL {first}))
        """)
        values = checked_counts(result, ("live", "candidate", "live_only", "candidate_only"))
        if (values["live_only"] > values["live"] or values["candidate_only"] > values["candidate"]
                or values["live"] - values["live_only"] != values["candidate"] - values["candidate_only"]):
            raise RuntimeError("Inconsistent verification row counts")
        return values

    pipelines = pipeline_snapshots()
    before = source_snapshot()
    reference = {"catalog": args.catalog, "live_schema": args.live_schema,
                 "candidate_schema": args.candidate_schema, "live_silver_schema": args.live_silver_schema,
                 "candidate_pipeline_id": args.candidate_pipeline_id}
    outputs_before = output_snapshot(cli, query, reference)
    source_manifest = reviewed_source_manifest()
    event_ids = {}
    for stream in STREAMS:
        table = f"{live}.bronze_{stream}"
        outcome, = query(event_identity_query(table, columns(table)))
        event_ids[stream] = checked_counts(outcome, ("repeated", "conflicting"))
    readings = {}
    for name in OUTPUTS:
        source_info = columns(f"{live}.{name}")
        if list(source_info.items()) != list(columns(f"{candidate}.{name}").items()):
            raise RuntimeError(f"Column name, type or order differs for {name}")
        fields = ", ".join(column(field) for field in source_info if (name, field) != (
            "gold_hospital_command_center", "snapshot_ts"
        ))
        readings[name] = counts(f"SELECT {fields} FROM {live}.{name}", f"SELECT {fields} FROM {candidate}.{name}")

    source_history = columns(cdc_view)
    candidate_history = columns(f"{candidate}.silver_patient_location_history")
    endpoints = {"__START_AT", "__END_AT"}
    if not endpoints <= source_history.keys() or source_history.keys() != candidate_history.keys():
        raise RuntimeError("Location history columns differ")
    for field in source_history:
        if field in endpoints:
            if source_history[field].lower() != "timestamp" or not candidate_history[field].lower().startswith("struct<"):
                raise RuntimeError(f"Unexpected history endpoint types for {field}")
        elif source_history[field] != candidate_history[field]:
            raise RuntimeError(f"Unexpected history field type for {field}")
    source_projection = ", ".join(map(column, source_history))
    normalized = ", ".join(
        f"{column(field)}.event_ts AS {column(field)}" if field in endpoints else column(field)
        for field in source_history
    )
    readings["normalized_cdc"] = counts(
        f"SELECT {source_projection} FROM {cdc_view}",
        f"SELECT {normalized} FROM {candidate}.silver_patient_location_history",
    )
    cdc_row, = query(cdc_integrity_query(
        f"{candidate}.silver_adt", f"{candidate}.silver_patient_location_history"))
    cdc_integrity = checked_counts(cdc_row, ("eligible", "distinct_events", "missing_intervals"))
    if (before != source_snapshot() or pipelines != pipeline_snapshots()
            or outputs_before != output_snapshot(cli, query, reference)
            or source_manifest != reviewed_source_manifest()):
        raise RuntimeError("Source/output identity/version or pipeline update/specification changed during verification")
    receipt = {
        "format_version": 4,
        "verification_status": "PASS",
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "catalog": args.catalog,
        "live_schema": args.live_schema,
        "live_silver_schema": args.live_silver_schema,
        "candidate_schema": args.candidate_schema,
        "candidate_pipeline_id": args.candidate_pipeline_id,
        "legacy_pipeline_id": LEGACY_PIPELINE_ID,
        **before,
        **pipelines,
        "output_snapshots": outputs_before,
        "reviewed_source_sha256": source_manifest,
        "event_ids": event_ids,
        "outputs": readings,
        "cdc_integrity": cdc_integrity,
        "repeat_verified": False,
    }
    try:
        # A first comparison must satisfy the same identity, nonempty-history
        # and complete-parity contract as a repeat or cutover preparation.
        validate_receipt(receipt)
        if args.previous_verification:
            previous = read_receipt(args.previous_verification)
            validate_repeat(previous, receipt)
            receipt["repeat_verified"] = True
    except (ValueError, argparse.ArgumentTypeError) as error:
        receipt["verification_status"] = "FAIL"
        receipt["failure_reason"] = str(error)
    serialized = json.dumps(receipt, indent=2) + "\n"
    if args.output:
        descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as output:
            output.write(serialized)
    print(serialized)
    return int(receipt["verification_status"] != "PASS")


if __name__ == "__main__":
    raise SystemExit(main())
