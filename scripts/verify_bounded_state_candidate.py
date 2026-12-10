"""Compare a completed isolated CareFlow state candidate with live outputs.

Run with an existing SQL warehouse and an authenticated Databricks CLI. The
script reads schemas, source versions and aggregate row differences only.
"""

import argparse
import json
import re
import subprocess
from time import monotonic, sleep


STREAMS = ("adt", "triage", "vitals", "chief_complaints")
OUTPUTS = (
    *(f"silver_{stream}" for stream in STREAMS),
    "silver_triage_quarantine",
    "gold_patient_360",
    "gold_hospital_command_center",
    "gold_department_hourly",
    "gold_live_alerts",
    "gold_triage_training",
)


def identifier(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise argparse.ArgumentTypeError(f"Invalid catalog or schema identifier: {value!r}")
    return value


def column(name):
    return "`" + name.replace("`", "``") + "`"


def read_query(cli, warehouse_id, statement, *, clock=monotonic, pause=sleep, timeout=60):
    """Bound a read-only verification statement and cancel when polling fails."""
    endpoint = "/api/2.0/sql/statements"
    if type(timeout) not in (int, float) or not 0 < timeout <= 300:
        raise ValueError("Invalid verification polling budget")
    deadline = clock() + timeout
    response = cli("api", "post", endpoint, payload={
        "warehouse_id": warehouse_id,
        "statement": statement,
        "wait_timeout": "15s",
        "on_wait_timeout": "CONTINUE",
    })
    statement_id = response.get("statement_id") if isinstance(response, dict) else None
    usable_id = isinstance(statement_id, str) and re.fullmatch(r"[0-9a-f-]{32,36}", statement_id)
    terminal = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
    known = terminal | {"PENDING", "RUNNING"}
    state = None
    try:
        while True:
            status = response.get("status") if isinstance(response, dict) else None
            reported_state = status.get("state") if isinstance(status, dict) else None
            if not isinstance(reported_state, str) or reported_state not in known:
                raise RuntimeError("Invalid verification statement status")
            if isinstance(response, dict) and response.get("statement_id", statement_id) != statement_id:
                raise RuntimeError("Verification statement identity changed")
            state = reported_state
            if state in terminal:
                break
            if not usable_id:
                raise RuntimeError("Invalid verification statement identity")
            if clock() >= deadline:
                raise TimeoutError("Read-only verification statement exceeded its polling budget")
            pause(min(2, max(0, deadline - clock())))
            if clock() >= deadline:
                raise TimeoutError("Read-only verification statement exceeded its polling budget")
            response = cli("api", "get", f"{endpoint}/{statement_id}")
        if state != "SUCCEEDED":
            raise RuntimeError("Read-only verification statement did not succeed")
        result = response.get("result")
        rows = result.get("data_array") if isinstance(result, dict) else None
        if not isinstance(rows, list):
            raise RuntimeError("Missing inline verification rows")
        manifest = response.get("manifest")
        if (not isinstance(manifest, dict) or manifest.get("truncated") is not False
                or type(manifest.get("total_row_count")) is not int
                or manifest["total_row_count"] != len(rows)
                or type(manifest.get("total_chunk_count")) is not int
                or manifest["total_chunk_count"] != 1
                or result.get("next_chunk_index") is not None
                or result.get("next_chunk_internal_link") is not None
                or any(not isinstance(row, list) for row in rows)):
            raise RuntimeError("Incomplete migration verification result")
        return rows
    except Exception:
        if usable_id and state not in terminal:
            try:
                cli("api", "post", f"{endpoint}/{statement_id}/cancel", payload={})
            except Exception:
                pass  # Preserve the original failure; never launch a replacement query.
        raise


def checked_counts(values, names):
    if len(values) != len(names):
        raise RuntimeError("Unexpected verification count shape")
    result = {}
    for name, value in zip(names, values):
        if type(value) is int and value >= 0:
            result[name] = value
        elif type(value) is str and re.fullmatch(r"[0-9]+", value):
            result[name] = int(value)
        else:
            raise RuntimeError("Invalid verification count")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", default="databricks")
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--catalog", type=identifier, default="workspace")
    parser.add_argument("--live-schema", type=identifier, default="careflow360")
    parser.add_argument("--live-silver-schema", type=identifier, default="careflow360_silver")
    parser.add_argument("--candidate-schema", type=identifier, required=True)
    parser.add_argument("--candidate-pipeline-id", required=True)
    args = parser.parse_args()
    if not args.candidate_schema.endswith("_state_v2") or args.candidate_schema == args.live_schema:
        parser.error("Use a distinct isolated candidate schema ending in _state_v2")

    def cli(*command, payload=None):
        invocation = [args.cli, *command, "-o", "json"]
        options = {"input": json.dumps(payload)} if payload is not None else {}
        if payload is not None:
            invocation.extend(["--json", "@-"])
        try:
            return json.loads(subprocess.run(
                invocation, text=True, capture_output=True, check=True, timeout=45, **options
            ).stdout)
        except (OSError, ValueError, subprocess.SubprocessError):
            raise RuntimeError("Databricks CLI verification request failed") from None

    def query(statement):
        return read_query(cli, args.warehouse_id, statement)

    live = f"{args.catalog}.{args.live_schema}"
    candidate = f"{args.catalog}.{args.candidate_schema}"
    cdc_view = f"{args.catalog}.{args.live_silver_schema}.patient_location_history"
    pipeline = cli("pipelines", "get", args.candidate_pipeline_id)["spec"]
    configuration = pipeline.get("configuration", {})
    if (pipeline.get("catalog") != args.catalog or pipeline.get("schema") != args.candidate_schema
            or configuration.get("careflow.streaming_state_profile") != "isolated_v2"
            or configuration.get("careflow.bronze_source_schema") != args.live_schema):
        raise RuntimeError("Candidate pipeline does not use the expected isolated source and destination")

    def completed_update_id():
        update = cli("pipelines", "list-updates", args.candidate_pipeline_id, "--max-results", "1")["updates"][0]
        if update["state"] != "COMPLETED" or update["full_refresh"]:
            raise RuntimeError("Candidate must have a completed incremental update")
        return update["update_id"]

    def source_versions():
        return {stream: int(query(f"DESCRIBE HISTORY {live}.bronze_{stream} LIMIT 1")[0][0]) for stream in STREAMS}

    def columns(table):
        return {col["name"]: (col.get("type_text") or col["type_name"]) for col in cli("tables", "get", table)["columns"]}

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

    before = source_versions()
    update_id = completed_update_id()
    event_ids = {}
    for stream in STREAMS:
        table = f"{live}.bronze_{stream}"
        payload = ", ".join(column(field) for field in columns(table) if field not in {"_source_file", "_ingest_ts"})
        outcome, = query(f"""
            SELECT count_if(occurrences > 1), count_if(payloads > 1)
            FROM (SELECT event_id, count(*) AS occurrences, count(DISTINCT struct({payload})) AS payloads
                  FROM {table} GROUP BY event_id)
        """)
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
    if before != source_versions() or update_id != completed_update_id():
        raise RuntimeError("Source versions or candidate update changed during verification")
    print(json.dumps({
        "source_versions": before,
        "candidate_update_id": update_id,
        "event_ids": event_ids,
        "outputs": readings,
    }, indent=2))
    output_differs = any(row["live_only"] or row["candidate_only"] for row in readings.values())
    conflicting_ids = any(row["conflicting"] for row in event_ids.values())
    return int(output_differs or conflicting_ids)


if __name__ == "__main__":
    raise SystemExit(main())
