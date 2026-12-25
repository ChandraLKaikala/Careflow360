"""Opt-in bounded-state lifecycle controls; inactive until a reviewed job patch is applied.

The default bundle does not import this module or submit candidate updates. The
native adapters use existing identities only. No function resets checkpoints,
changes a pipeline graph, drops data, or changes job settings.
"""
from __future__ import annotations

import copy
import base64
import hashlib
import json
import os
from pathlib import Path
import re
from time import monotonic, sleep
from datetime import datetime, timezone

from prepare_bounded_state_cutover import (
    normalized_definition, normalized_grants,
    validate_bound_job, validate_plan,
)
from verify_bounded_state_candidate import (
    BOUND_JOB_ID, LEGACY_PIPELINE_ID, OUTPUTS, STREAMS, UUID, canonical_digest,
    checked_counts, column, column_contract, event_identity_query, identifier,
    latest_completed_update, reviewed_source_manifest, table_identity,
)


def private_json(path, value):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(value, output, sort_keys=True, indent=2, allow_nan=False)
        output.write("\n")


def source_snapshot(cli, query, catalog, schema):
    result = {}
    for stream in STREAMS:
        name = f"{identifier(catalog)}.{identifier(schema)}.bronze_{stream}"
        table = cli("tables", "get", name)
        rows = query(f"DESCRIBE HISTORY {name} LIMIT 1")
        if len(rows) != 1 or not rows[0]:
            raise ValueError("Missing retained Bronze version")
        result[stream] = {"name": name, "table_id": table_identity(table, name),
                          "version": checked_counts([rows[0][0]], ("version",))["version"]}
    if len({item["table_id"] for item in result.values()}) != 4:
        raise ValueError("Bronze identities are aliased")
    return result


def retained_state_snapshot(cli, query, catalog, schema):
    """Five legacy streaming outputs stay retained and idle during Bronze-only updates."""
    result = {}
    for name in [*(f"silver_{stream}" for stream in STREAMS), "silver_patient_location_history"]:
        full_name = f"{identifier(catalog)}.{identifier(schema)}.{name}"
        table = cli("tables", "get", full_name)
        if table.get("table_type") != "STREAMING_TABLE" or table.get("pipeline_id") != LEGACY_PIPELINE_ID:
            raise ValueError("Legacy streaming output ownership changed")
        rows = query(f"DESCRIBE HISTORY {full_name} LIMIT 1")
        if len(rows) != 1 or not rows[0]:
            raise ValueError("Missing retained legacy state evidence")
        result[full_name] = {"table_id": table_identity(table, full_name),
                             "version": checked_counts([rows[0][0]], ("version",))["version"],
                             "schema_sha256": canonical_digest(column_contract(table))}
    if len({item["table_id"] for item in result.values()}) != len(result):
        raise ValueError("Legacy streaming output identities are aliased")
    return result


def selected_bronze_flows(query, catalog, schema, update_id):
    """Require native event evidence for exactly four completed Bronze flows."""
    if not isinstance(update_id, str) or not UUID.fullmatch(update_id):
        raise ValueError("Invalid selected-update identity")
    root = f"{identifier(catalog)}.{identifier(schema)}"
    # Lakeflow records a status-free executor metric after COMPLETED. Ignore
    # only the known metrics payload, matching the maintenance continuity gate.
    milliseconds = r'(?:0|[1-9][0-9]{0,17})'
    executor_times = (
        r'^[{]"flow_progress":[{]"metrics":[{]"executor_time_ms":' + milliseconds
        + r',"executor_cpu_time_ms":' + milliseconds + r'[}][}][}]$'
    )
    rows = query(f"""
        WITH heads AS (
          SELECT origin.flow_name AS flow_name,
                 get_json_object(details, '$.flow_progress.status') AS status,
                 dense_rank() OVER (PARTITION BY origin.flow_name ORDER BY timestamp DESC) AS rank
          FROM event_log(TABLE({root}.bronze_adt))
          WHERE origin.update_id = '{update_id}' AND event_type = 'flow_progress'
            AND NOT coalesce(level = 'METRICS' AND details RLIKE '{executor_times}', false)
        )
        SELECT flow_name, max(status), count(*) FROM heads WHERE rank = 1 GROUP BY flow_name
    """)
    expected = {f"{root}.bronze_{stream}" for stream in STREAMS}
    observed = {}
    for row in rows:
        if (not isinstance(row, (list, tuple)) or len(row) != 3 or row[0] in observed
                or row[0] not in expected or row[1] != "COMPLETED"
                or checked_counts([row[2]], ("heads",))["heads"] != 1):
            raise ValueError("Selected update ran unexpected, incomplete or ambiguous flows")
        observed[row[0]] = row[1]
    if set(observed) != expected:
        raise ValueError("Native flow evidence does not prove a Bronze-only update")
    return sorted(observed)


def checked_update(cli, pipeline_id, update_id, selection):
    response = cli("pipelines", "get-update", pipeline_id, update_id)
    update = response.get("update") if isinstance(response, dict) else None
    return validate_update_evidence(update, pipeline_id, update_id, selection)


def validate_update_evidence(update, pipeline_id, update_id, selection):
    if (not isinstance(update, dict) or update.get("pipeline_id") != pipeline_id
            or update.get("update_id") != update_id or update.get("full_refresh") is not False
            or any(key in update and update[key] != [] for key in
                   ("full_refresh_selection", "reset_checkpoint_selection", "refresh_flow_selection"))
            or "parameters" in update and update["parameters"] != {}
            or update.get("mode") not in (None, "DEFAULT")
            or update.get("refresh_selection", []) != selection
            or update.get("validate_only", False) is not False or update.get("test_only", False) is not False):
        raise ValueError("Native update does not match the approved incremental selection")
    return update


def validate_refresh_selection(selection):
    if (not isinstance(selection, list) or len(selection) > len(STREAMS)
            or any(not isinstance(table, str) or not re.fullmatch(
                r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\.bronze_(?:adt|triage|vitals|chief_complaints)",
                table,
            ) for table in selection)
            or len({table.casefold() for table in selection}) != len(selection)):
        raise ValueError("Invalid incremental selection")


def start_incremental(cli, pipeline_id, selection, record, *, timeout=900,
                      clock=monotonic, pause=sleep):
    """Submit once. An uncertain acknowledgement is retained, never resubmitted."""
    if not isinstance(pipeline_id, str) or not UUID.fullmatch(pipeline_id):
        raise ValueError("Invalid approved pipeline identity")
    validate_refresh_selection(selection)
    if type(timeout) not in (int, float) or not 0 < timeout <= 1800:
        raise ValueError("Invalid update time budget")
    before = cli("pipelines", "get", pipeline_id)
    spec = before.get("spec") if isinstance(before, dict) else None
    if (not isinstance(spec, dict) or before.get("pipeline_id") != pipeline_id or before.get("state") != "IDLE"
            or spec.get("continuous") is not False or spec.get("serverless") is not True):
        raise ValueError("Approved pipeline must be idle and triggered")
    request = {"full_refresh": False, "refresh_selection": selection}
    record("SUBMISSION_INTENT", {"pipeline_id": pipeline_id, "request": request})
    try:
        response = cli("pipelines", "start-update", pipeline_id, payload=request)
        update_id = response.get("update_id")
        if not isinstance(update_id, str) or not UUID.fullmatch(update_id):
            raise ValueError("Missing submitted update identity")
    except Exception:
        record("SUBMISSION_UNCERTAIN", {"pipeline_id": pipeline_id})
        raise RuntimeError("Update acknowledgement uncertain; reconcile the recorded intent before any new submission") from None
    record("SUBMITTED", {"pipeline_id": pipeline_id, "update_id": update_id})
    deadline = clock() + timeout
    active = {"QUEUED", "CREATED", "WAITING_FOR_RESOURCES", "INITIALIZING", "RESETTING",
              "SETTING_UP_TABLES", "RUNNING", "STOPPING"}
    while True:
        if clock() >= deadline:
            record("TIMEOUT", {"pipeline_id": pipeline_id, "update_id": update_id})
            raise TimeoutError("Update is still unresolved; do not submit a replacement")
        update = checked_update(cli, pipeline_id, update_id, selection)
        state = update.get("state")
        if state == "COMPLETED":
            record("COMPLETED", update)
            return update
        if state not in active or state == "RESETTING":
            record("FAILED", update)
            raise RuntimeError("Incremental update failed, reset state, or returned an unknown state")
        pause(min(5, max(0, deadline - clock())))


def consumer_fingerprint(table, grants):
    if (not isinstance(table, dict) or table.get("table_type") != "VIEW"
            or not UUID.fullmatch(str(table.get("table_id", "")))
            or not isinstance(table.get("owner"), str) or not table["owner"]
            or not isinstance(table.get("view_definition"), str) or not table["view_definition"].strip()
            or not isinstance(table.get("full_name"), str) or not table["full_name"]):
        raise ValueError("Missing persistent consumer identity")
    return {"view": table["full_name"], "table_id": table["table_id"],
            "owner_sha256": canonical_digest(table["owner"]),
            "grants_sha256": canonical_digest(normalized_grants(grants)),
            "schema_sha256": canonical_digest(column_contract(table)),
            "definition_sha256": canonical_digest(normalized_definition(table["view_definition"]))}


def verify_consumer_routes(cli, contract):
    for expected in contract["consumer_routes"]:
        actual = consumer_fingerprint(cli("tables", "get", expected["view"]),
                                      cli("grants", "get", "table", expected["view"]))
        if actual != expected:
            raise ValueError("Persistent consumer route, identity, owner, grants or schema changed")


def verify_candidate_objects(cli, query, contract):
    versions = {}
    for name, expected in contract["candidate_outputs"].items():
        table = cli("tables", "get", name)
        if not isinstance(table, dict) or table.get("full_name") != name:
            raise ValueError("Candidate producer readback did not confirm the requested name")
        actual = {"table_id": table.get("table_id"), "table_type": table.get("table_type"),
                  "pipeline_id": table.get("pipeline_id"), "schema_sha256": canonical_digest(column_contract(table))}
        if actual != {key: value for key, value in expected.items() if key != "version"}:
            raise ValueError("Candidate producer identity, ownership or schema changed")
        if table["table_type"] == "STREAMING_TABLE":
            rows = query(f"DESCRIBE HISTORY {name} LIMIT 1")
            if str(table.get("data_source_format", "")).upper() != "DELTA" or len(rows) != 1 or not rows[0]:
                raise ValueError("Missing candidate stream Delta evidence")
            versions[name] = checked_counts([rows[0][0]], ("version",))["version"]
            if versions[name] < expected["version"]:
                raise ValueError("Candidate stream version rewound")
    return versions


def canonical_workspace_path(value):
    if (not isinstance(value, str) or not value.startswith("/Workspace/")
            or any(part in {"", ".", ".."} or part != part.strip() for part in value.split("/")[2:])
            or any(ord(char) < 32 or ord(char) == 127 for char in value)):
        raise ValueError("Expected a canonical deployed workspace path")
    return value


def source_bindings(cli, spec, local_paths):
    """Resolve reviewed pipeline files without accepting an unrelated exported copy."""
    libraries = spec.get("libraries")
    if not isinstance(libraries, list) or not libraries:
        raise ValueError("Pipeline source libraries are missing")
    resolved = []
    for library in libraries:
        if not isinstance(library, dict) or len(library) != 1:
            raise ValueError("Unsupported pipeline library shape")
        kind, value = next(iter(library.items()))
        if not isinstance(value, dict):
            raise ValueError("Invalid source library")
        if kind in {"file", "notebook"} and set(value) == {"path"}:
            resolved.append((canonical_workspace_path(value["path"]), "SOURCE" if kind == "notebook" else "RAW"))
        elif kind == "glob" and set(value) == {"include"} and str(value["include"]).endswith("/src/pipelines/**"):
            folder = canonical_workspace_path(value["include"][:-3])
            listing = cli("api", "get", "/api/2.0/workspace/list?path=" + quote_path(folder))
            objects = listing.get("objects") if isinstance(listing, dict) else None
            if (not isinstance(objects, list) or listing.get("next_page_token") or listing.get("has_more")
                    or any(not isinstance(item, dict) or item.get("object_type") not in {"FILE", "NOTEBOOK"}
                           for item in objects)):
                raise ValueError("Pipeline glob cannot be resolved to a complete reviewed file set")
            for item in objects:
                path = canonical_workspace_path(item.get("path"))
                if path.rsplit("/", 1)[0] != folder:
                    raise ValueError("Pipeline glob inventory returned a foreign path")
                resolved.append((path, "SOURCE" if item["object_type"] == "NOTEBOOK" else "RAW"))
        else:
            raise ValueError("Pipeline has an unreviewed library or glob")
    result = []
    for local in local_paths:
        matches = [(path, kind) for path, kind in resolved
                   if isinstance(path, str) and path.startswith("/Workspace/") and path.endswith("/" + local)]
        if len(matches) != 1:
            raise ValueError("Deployed pipeline library does not uniquely match reviewed source")
        path, kind = matches[0]
        result.append({"local_path": local, "workspace_path": path, "format": kind,
                       "sha256": hashlib.sha256((Path(__file__).resolve().parents[1] / local).read_bytes()).hexdigest()})
    if len(resolved) != len(result):
        raise ValueError("Unexpected deployed pipeline library content")
    return result


def quote_path(value):
    from urllib.parse import quote
    return quote(value, safe="")


def verify_deployed_sources(cli, bindings):
    local_root = Path(__file__).resolve().parents[1]
    observed = []
    for binding in bindings:
        if (binding["local_path"] not in {"src/pipelines/01_bronze.py", "src/pipelines/02_silver.py",
                                         "src/pipelines/03_gold.py", "src/notebooks/03_create_views.py"}
                or binding["format"] not in {"RAW", "SOURCE"}):
            raise ValueError("Unsupported deployed source binding")
        workspace_path = canonical_workspace_path(binding.get("workspace_path"))
        local = (local_root / binding["local_path"]).read_bytes()
        response = cli("api", "get", "/api/2.0/workspace/export?path=" + quote_path(workspace_path)
                       + "&format=" + binding["format"])
        content = response.get("content") if isinstance(response, dict) else None
        if not isinstance(content, str) or len(content) > 2097152:
            raise ValueError("Missing or oversized deployed source export")
        try:
            exported = base64.b64decode(content, validate=True)
        except (ValueError, TypeError):
            raise ValueError("Invalid deployed source encoding") from None
        if hashlib.sha256(local).hexdigest() != binding["sha256"] or exported != local:
            raise ValueError("Deployed source differs from the reviewed exact local bytes")
        observed.append(dict(binding))
    return observed


def validate_contract(contract):
    if (not isinstance(contract, dict) or type(contract.get("format_version")) is not int or contract["format_version"] != 1
            or contract.get("job_id") != BOUND_JOB_ID or contract.get("legacy_pipeline_id") != LEGACY_PIPELINE_ID
            or not isinstance(contract.get("candidate_pipeline_id"), str)
            or not UUID.fullmatch(contract["candidate_pipeline_id"])
            or contract["candidate_pipeline_id"] == LEGACY_PIPELINE_ID):
        raise ValueError("Invalid bounded-state lifecycle identities")
    for key in ("catalog", "legacy_schema", "candidate_schema", "silver_schema", "gold_schema"):
        identifier(contract.get(key, ""))
    if (not contract["candidate_schema"].endswith("_state_v2")
            or contract["candidate_schema"].casefold() in
            {contract[key].casefold() for key in ("legacy_schema", "silver_schema", "gold_schema")}):
        raise ValueError("Lifecycle requires a distinct isolated candidate schema")
    if contract.get("reviewed_source_sha256") != reviewed_source_manifest():
        raise ValueError("Lifecycle binding no longer matches reviewed local source")
    if contract.get("sha256") != canonical_digest({k: v for k, v in contract.items() if k != "sha256"}):
        raise ValueError("Lifecycle binding checksum mismatch")
    ids = contract.get("source_table_ids")
    if (not isinstance(ids, dict) or set(ids) != set(STREAMS)
            or any(not isinstance(v, str) or not UUID.fullmatch(v) for v in ids.values())
            or len(set(ids.values())) != 4):
        raise ValueError("Incomplete retained Bronze identity binding")
    routes = contract.get("consumer_routes")
    expected_names = {f"{contract['catalog']}.{contract['silver_schema'] if n.startswith('silver_') else contract['gold_schema']}.{n.split('_', 1)[1]}"
                      for n in (*OUTPUTS, "silver_patient_location_history")}
    if (not isinstance(routes, list) or len(routes) != 12
            or any(not isinstance(r, dict) for r in routes)
            or {r.get("view") for r in routes} != expected_names
            or len({r.get("table_id") for r in routes}) != 12):
        raise ValueError("Incomplete persistent consumer inventory")
    for route in routes:
        if (set(route) != {"view", "table_id", "owner_sha256", "grants_sha256", "schema_sha256", "definition_sha256"}
                or not UUID.fullmatch(str(route["table_id"]))
                or any(not isinstance(route[key], str) or not re.fullmatch(r"[a-f0-9]{64}", route[key])
                       for key in ("owner_sha256", "grants_sha256", "schema_sha256", "definition_sha256"))):
            raise ValueError("Invalid consumer fingerprint")
    retained = contract.get("retained_legacy_state")
    expected_legacy = {f"{contract['catalog']}.{contract['legacy_schema']}.{name}"
                       for name in [*(f"silver_{s}" for s in STREAMS), "silver_patient_location_history"]}
    if not isinstance(retained, dict) or set(retained) != expected_legacy:
        raise ValueError("Incomplete retained legacy state binding")
    for item in retained.values():
        if (not isinstance(item, dict) or set(item) != {"table_id", "version", "schema_sha256"}
                or not UUID.fullmatch(str(item["table_id"])) or type(item["version"]) is not int or item["version"] < 0
                or not re.fullmatch(r"[a-f0-9]{64}", str(item["schema_sha256"]))):
            raise ValueError("Invalid retained legacy state identity")
    producers = contract.get("candidate_outputs")
    expected_producers = {f"{contract['catalog']}.{contract['candidate_schema']}.{name}"
                          for name in (*OUTPUTS, "silver_patient_location_history")}
    if not isinstance(producers, dict) or set(producers) != expected_producers:
        raise ValueError("Incomplete candidate output inventory")
    for name, item in producers.items():
        streaming = name.rsplit(".", 1)[1] in {*(f"silver_{s}" for s in STREAMS), "silver_patient_location_history"}
        keys = {"table_id", "table_type", "schema_sha256", "pipeline_id"} | ({"version"} if streaming else set())
        if (not isinstance(item, dict) or set(item) != keys or not UUID.fullmatch(str(item["table_id"]))
                or item["pipeline_id"] != contract["candidate_pipeline_id"]
                or item["table_type"] != ("STREAMING_TABLE" if streaming else "MATERIALIZED_VIEW")
                or not re.fullmatch(r"[a-f0-9]{64}", str(item["schema_sha256"]))
                or streaming and (type(item["version"]) is not int or item["version"] < 0)):
            raise ValueError("Invalid candidate output binding")
    all_ids = [*ids.values(), *(r["table_id"] for r in routes), *(r["table_id"] for r in retained.values()),
               *(r["table_id"] for r in producers.values())]
    if len(all_ids) != len(set(all_ids)):
        raise ValueError("Aliased lifecycle object identities")
    if (not isinstance(contract.get("pipeline_spec_sha256"), dict)
            or set(contract["pipeline_spec_sha256"]) != {"legacy", "candidate"}
            or any(not re.fullmatch(r"[a-f0-9]{64}", str(value)) for value in contract["pipeline_spec_sha256"].values())):
        raise ValueError("Invalid pipeline specification binding")
    bindings = contract.get("deployed_sources")
    expected_bindings = {("legacy", "src/pipelines/01_bronze.py"), ("legacy", "src/pipelines/02_silver.py"),
                         ("legacy", "src/pipelines/03_gold.py"), ("candidate", "src/pipelines/02_silver.py"),
                         ("candidate", "src/pipelines/03_gold.py"), ("presentation", "src/notebooks/03_create_views.py")}
    if (not isinstance(bindings, list) or len(bindings) != 6 or any(not isinstance(v, dict) for v in bindings)
            or {(v.get("role"), v.get("local_path")) for v in bindings} != expected_bindings):
        raise ValueError("Incomplete deployed source binding")
    if contract.get("runtime_module_sha256") != hashlib.sha256(Path(__file__).read_bytes()).hexdigest():
        raise ValueError("Unreviewed lifecycle runtime module")
    if not re.fullmatch(r"[a-f0-9]{64}", str(contract.get("job_settings_sha256", ""))):
        raise ValueError("Missing persistent job routing fingerprint")
    return contract


def job_settings_fingerprint(settings):
    """Bind complete routing without a circular contract hash or schedule toggle."""
    value = copy.deepcopy(settings)
    if (not isinstance(value, dict) or not isinstance(value.get("schedule"), dict)
            or value["schedule"].get("pause_status") not in {"PAUSED", "UNPAUSED"}):
        raise ValueError("Missing bound job schedule state")
    value["schedule"].pop("pause_status")
    for task in value.get("tasks", []):
        if task.get("task_key") == "create_presentation_views":
            task.get("notebook_task", {}).get("base_parameters", {}).pop("bounded_state_contract", None)
    return canonical_digest(value)


def verify_bound_lifecycle_job(cli, contract):
    job = cli("jobs", "get", BOUND_JOB_ID)
    if (not isinstance(job, dict) or str(job.get("job_id")) != BOUND_JOB_ID
            or job_settings_fingerprint(job.get("settings")) != contract["job_settings_sha256"]):
        raise ValueError("Actual seven-task lifecycle routing changed after preparation")
    task = next(t for t in job["settings"]["tasks"] if t.get("task_key") == "create_presentation_views")
    encoded = task.get("notebook_task", {}).get("base_parameters", {}).get("bounded_state_contract")
    if not isinstance(encoded, str) or len(encoded.encode("utf-8")) > 65536:
        raise ValueError("Persisted lifecycle contract is missing or oversized")
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate persisted lifecycle contract key")
            result[key] = value
        return result
    def reject_constant(value):
        raise ValueError("Invalid persisted lifecycle JSON constant")
    if json.loads(encoded, object_pairs_hook=unique_pairs, parse_constant=reject_constant) != contract:
        raise ValueError("Persisted lifecycle contract differs from this active run")
    return job["settings"]


def require_run_phase(value, phase):
    """Require current Jobs status; accept an agreeing legacy state if supplied."""
    modern, legacy = value.get("status"), value.get("state")
    if "status" not in value and "state" not in value:
        raise ValueError("Missing lifecycle run status")
    expected = "TERMINATED" if phase == "SUCCESS" else phase
    if "status" in value:
        if not isinstance(modern, dict) or modern.get("state") != expected:
            raise ValueError("Unexpected lifecycle run status")
        details = modern.get("termination_details")
        if ((phase == "SUCCESS" and (not isinstance(details, dict) or details.get("code") != "SUCCESS"))
                or (phase == "RUNNING" and details not in (None, {}))):
            raise ValueError("Contradictory lifecycle run status")
    if "state" in value:
        if (not isinstance(legacy, dict) or legacy.get("life_cycle_state") != expected
                or legacy.get("user_cancelled_or_timedout", False) is not False
                or (phase == "SUCCESS" and legacy.get("result_state") != "SUCCESS")
                or (phase == "RUNNING" and legacy.get("result_state") is not None)):
            raise ValueError("Unexpected or contradictory lifecycle run state")


def verify_run_context(cli, contract, run_id):
    if not isinstance(run_id, str) or not re.fullmatch(r"[1-9][0-9]{0,19}", run_id):
        raise ValueError("Bounded lifecycle must run in the configured bound job context")
    settings = verify_bound_lifecycle_job(cli, contract)
    run = cli("api", "get", f"/api/2.2/jobs/runs/get?run_id={run_id}&include_history=true")
    if (not isinstance(run, dict) or str(run.get("job_id")) != BOUND_JOB_ID
            or str(run.get("run_id")) != run_id or run.get("overriding_parameters") not in (None, {})
            or run.get("job_parameters") not in (None, []) or run.get("next_page_token")
            or not isinstance(run.get("tasks"), list)):
        raise ValueError("Unverified run identity, truncation or runtime parameter overrides")
    tasks = {task.get("task_key"): task for task in run["tasks"] if isinstance(task, dict)}
    if (len(run["tasks"]) != 7 or set(tasks) != {"generate_sample_events", "refresh_lakehouse", "create_presentation_views",
                                               "create_policy_docs", "train_triage_model", "validate_project", "maintenance"}):
        raise ValueError("The active run must contain all seven original tasks")
    presentation = tasks["create_presentation_views"]
    require_run_phase(run, "RUNNING")
    require_run_phase(presentation, "RUNNING")
    # A repair can force a disabled task to execute and reruns the presentation
    # notebook from its beginning. Neither that nor a retry may silently submit
    # another candidate update after an uncertain acknowledgement.
    history = run.get("repair_history", [])
    if (any(type(value.get("attempt_number")) is not int or value["attempt_number"] != 0
            for value in (run, presentation))
            or (run.get("original_attempt_run_id") is not None and str(run["original_attempt_run_id"]) != run_id)
            or not isinstance(history, list) or len(history) > 1
            or any(not isinstance(item, dict) or item.get("type") != "ORIGINAL" for item in history)):
        raise ValueError("Only a verified original attempt may refresh the candidate; reconcile retries or repairs first")
    refresh = tasks.get("refresh_lakehouse", {})
    expected = {"pipeline_id": LEGACY_PIPELINE_ID, "full_refresh": False,
                "refresh_selection": [f"{contract['catalog']}.{contract['legacy_schema']}.bronze_{s}" for s in STREAMS]}
    if refresh.get("pipeline_task") != expected:
        raise ValueError("This run did not complete the approved Bronze-only task")
    require_run_phase(refresh, "SUCCESS")
    for expected_task in settings["tasks"]:
        actual = tasks[expected_task["task_key"]]
        if type(actual.get("disabled", False)) is not bool:
            raise ValueError("Actual run task enablement must be an explicit boolean")
        for key, default in (("depends_on", []), ("run_if", "ALL_SUCCESS"), ("max_retries", 0),
                             ("retry_on_timeout", False), ("disabled", False),
                             ("timeout_seconds", 0), ("environment_key", None)):
            if actual.get(key, default) != expected_task.get(key, default):
                raise ValueError("Actual run dependencies, retry policy, environment or time budget differ")
        kind = "pipeline_task" if "pipeline_task" in expected_task else "notebook_task"
        if {k for k, v in actual.items() if k.endswith("_task") and v is not None} != {kind}:
            raise ValueError("Actual run task role differs from the approved lifecycle")
        if kind == "pipeline_task":
            continue
        notebook = actual.get(kind)
        approved = expected_task[kind]
        if (not isinstance(notebook, dict)
                or notebook.get("notebook_path") != approved.get("notebook_path")
                or notebook.get("source", "WORKSPACE") != approved.get("source", "WORKSPACE")
                or notebook.get("warehouse_id") != approved.get("warehouse_id")):
            raise ValueError("Actual run notebook source differs from the approved lifecycle")
        parameters = notebook.get("base_parameters")
        expected_parameters = approved.get("base_parameters", {})
        if not isinstance(parameters, dict) or set(parameters) != set(expected_parameters):
            raise ValueError("Actual run notebook parameter inventory differs")
        for key, value in expected_parameters.items():
            observed = parameters[key]
            if observed == value:
                continue
            if value == "{{job.run_id}}" and observed == run_id:
                continue
            if value == "{{job.start_time.timestamp_ms}}" and observed == str(run.get("start_time")):
                continue
            # Jobs can return resolved task values separately. Require the
            # explicit native resolved value for these original three bindings;
            # never waive a static schema, retention or contract parameter.
            known = {"replay_run_id": "{{tasks.generate_sample_events.values.run_id}}",
                     "expected_run_id": "{{tasks.generate_sample_events.values.run_id}}",
                     "expected_new_patients": "{{tasks.generate_sample_events.values.num_patients}}",
                     "allow_intake_backlog": "{{tasks.train_triage_model.values.intake_backlog}}"}
            resolved = actual.get("resolved_values", {}).get("notebook_task", {}).get("base_parameters", {})
            if key in known and value == known[key] and isinstance(observed, str) and resolved.get(key) == observed:
                continue
            raise ValueError("Actual run notebook routing or parameters differ from the approved lifecycle")
    return run_id


def alias_definition(catalog, legacy_schema, fields):
    return f"SELECT {', '.join(column(item[0]) for item in fields)} FROM {identifier(catalog)}.{identifier(legacy_schema)}.bronze_vitals"


def verify_vital_alias(cli, contract):
    name = f"{contract['catalog']}.{contract['candidate_schema']}.bronze_vitals"
    table = cli("tables", "get", name)
    original = cli("tables", "get", f"{contract['catalog']}.{contract['legacy_schema']}.bronze_vitals")
    if (table.get("full_name") != name or table.get("table_type") != "VIEW" or table.get("pipeline_id")
            or column_contract(table) != column_contract(original)
            or normalized_definition(table.get("view_definition", "")) != normalized_definition(
                alias_definition(contract["catalog"], contract["legacy_schema"], column_contract(original)))):
        raise ValueError("Candidate ML alias must read only the retained original Bronze vitals")


def valid_bronze_condition(stream):
    common = " AND ".join(f"{key} IS NOT NULL AND length(trim({key})) > 0"
                          for key in ("event_id", "patient_id", "encounter_id"))
    common += " AND event_ts IS NOT NULL AND _ingest_ts IS NOT NULL AND event_ts <= _ingest_ts + INTERVAL 5 MINUTES"
    extra = {"triage": "triage_acuity BETWEEN 1 AND 5 AND age BETWEEN 0 AND 120",
             "adt": "event_type IN ('A01_ADMIT','A02_TRANSFER','A03_DISCHARGE')",
             "chief_complaints": "chief_complaint_raw IS NOT NULL AND length(trim(chief_complaint_raw)) > 0",
             "vitals": "true"}
    return common + " AND " + extra[stream]


def reconcile_retained_history(cli, query, contract):
    """Require permanent business identity/payload coverage beyond the watermark."""
    result = {}
    for stream in STREAMS:
        bronze = f"{contract['catalog']}.{contract['legacy_schema']}.bronze_{stream}"
        silver = f"{contract['catalog']}.{contract['candidate_schema']}.silver_{stream}"
        fields = column_contract(cli("tables", "get", bronze))
        identity_rows = query(event_identity_query(bronze, [name for name, _ in fields]))
        if len(identity_rows) != 1:
            raise ValueError("Missing retained event identity evidence")
        identity = checked_counts(identity_rows[0], ("repeated", "conflicting"))
        if identity["conflicting"]:
            raise ValueError("Conflicting retained event identities cannot be waived")
        business = [(name, kind) for name, kind in fields if name not in {"_source_file", "_ingest_ts"}]
        candidate_fields = dict(column_contract(cli("tables", "get", silver)))
        if any(candidate_fields.get(name) != kind for name, kind in business):
            raise ValueError("Candidate retained-history field types changed")
        projection = ", ".join(column(name) for name, _ in business)
        baseline = f"SELECT DISTINCT {projection} FROM {bronze} WHERE {valid_bronze_condition(stream)}"
        candidate = f"SELECT {projection} FROM {silver}"
        rows = query(f"""SELECT (SELECT count(*) FROM ({baseline})),
            (SELECT count(*) FROM ({candidate})),
            (SELECT count(*) FROM ({baseline} EXCEPT ALL {candidate})),
            (SELECT count(*) FROM ({candidate} EXCEPT ALL {baseline}))""")
        if len(rows) != 1:
            raise ValueError("Missing retained-history reconciliation")
        counts = checked_counts(rows[0], ("bronze", "candidate", "missing", "unexpected"))
        if counts["missing"] or counts["unexpected"] or counts["bronze"] != counts["candidate"]:
            raise ValueError("Retained-history reconciliation failed; late-event recovery requires review")
        result[stream] = {**identity, **counts}
    return result


def refresh_candidate(cli, query, contract, record, *, job_run_id):
    """Future daily hook: validate Bronze-only update, refresh candidate, retain routes."""
    validate_contract(contract)
    verify_run_context(cli, contract, job_run_id)
    legacy_spec, legacy_update = latest_completed_update(cli, LEGACY_PIPELINE_ID)
    candidate_spec, _ = latest_completed_update(cli, contract["candidate_pipeline_id"])
    if {"legacy": canonical_digest(legacy_spec), "candidate": canonical_digest(candidate_spec)} != contract["pipeline_spec_sha256"]:
        raise ValueError("Approved pipeline specification changed")
    for role, spec, paths in (("legacy", legacy_spec, ["src/pipelines/01_bronze.py", "src/pipelines/02_silver.py", "src/pipelines/03_gold.py"]),
                              ("candidate", candidate_spec, ["src/pipelines/02_silver.py", "src/pipelines/03_gold.py"])):
        actual = [{**item, "role": role} for item in source_bindings(cli, spec, paths)]
        if actual != [item for item in contract["deployed_sources"] if item["role"] == role]:
            raise ValueError("Pipeline source bindings changed")
    selection = [f"{contract['catalog']}.{contract['legacy_schema']}.bronze_{s}" for s in STREAMS]
    update = checked_update(cli, LEGACY_PIPELINE_ID, legacy_update, selection)
    if update.get("state") != "COMPLETED":
        raise ValueError("Legacy Bronze-only update is not complete")
    selected_bronze_flows(query, contract["catalog"], contract["legacy_schema"], legacy_update)
    if retained_state_snapshot(cli, query, contract["catalog"], contract["legacy_schema"]) != contract["retained_legacy_state"]:
        raise ValueError("Legacy Silver state advanced or changed after approved migration")
    before = source_snapshot(cli, query, contract["catalog"], contract["legacy_schema"])
    if {key: item["table_id"] for key, item in before.items()} != contract["source_table_ids"]:
        raise ValueError("Retained Bronze tables were replaced")
    verify_consumer_routes(cli, contract)
    verify_vital_alias(cli, contract)
    verify_deployed_sources(cli, contract["deployed_sources"])
    output_versions = verify_candidate_objects(cli, query, contract)
    verify_run_context(cli, contract, job_run_id)
    completed = start_incremental(cli, contract["candidate_pipeline_id"], [], record, timeout=300)
    completed_versions = verify_candidate_objects(cli, query, contract)
    result = reconcile_retained_history(cli, query, contract)
    if result["triage"]["bronze"] == 0:
        raise ValueError("Empty retained history cannot certify an active lifecycle")
    if (before != source_snapshot(cli, query, contract["catalog"], contract["legacy_schema"])
            or retained_state_snapshot(cli, query, contract["catalog"], contract["legacy_schema"]) != contract["retained_legacy_state"]):
        raise ValueError("Source or retained legacy state drifted during candidate refresh")
    verify_consumer_routes(cli, contract)
    verify_vital_alias(cli, contract)
    verify_deployed_sources(cli, contract["deployed_sources"])
    after_versions = verify_candidate_objects(cli, query, contract)
    if (after_versions != completed_versions
            or any(after_versions[name] < value for name, value in output_versions.items())):
        raise ValueError("Candidate output drifted or rewound during reconciliation")
    for role, pipeline_id, expected_update in (("legacy", LEGACY_PIPELINE_ID, legacy_update),
                                               ("candidate", contract["candidate_pipeline_id"], completed["update_id"])):
        spec, update_id = latest_completed_update(cli, pipeline_id)
        if update_id != expected_update or canonical_digest(spec) != contract["pipeline_spec_sha256"][role]:
            raise ValueError("Pipeline update or specification drifted during reconciliation")
    verify_run_context(cli, contract, job_run_id)
    validate_contract(contract)
    record("CYCLE_VERIFIED", {"candidate_update_id": completed["update_id"], "source_snapshot": before,
                              "retained_history": result})
    return contract["candidate_schema"]


def build_lifecycle_plan(cutover, native, job, bronze_vitals, existing_candidate_names, *, now=None):
    """Prepare complete, inactive job settings and inverse; never apply them."""
    validate_plan(cutover, now=now)
    second = cutover["verifications"][1]
    validate_bound_job(job, BOUND_JOB_ID, second["candidate_pipeline_id"], expected_presentation=cutover["presentation_binding"])
    if canonical_digest(job["settings"]) != cutover["bound_job_settings_sha256"]:
        raise ValueError("Bound job settings changed since cutover preparation")
    if (not isinstance(native, dict) or type(native.get("format_version")) is not int
            or native["format_version"] != 1
            or native.get("status") != "PASS_NATIVE_PROTOCOL"
            or native.get("source_table_ids") != second["source_table_ids"]
            or native.get("source_versions") != second["source_versions"]
            or native.get("verification_digests") != [canonical_digest(v) for v in cutover["verifications"]]
            or native.get("reviewed_source_sha256") != reviewed_source_manifest()
            or native.get("candidate_pipeline_id") != second["candidate_pipeline_id"]
            or native.get("legacy_pipeline_id") != LEGACY_PIPELINE_ID):
        raise ValueError("Current native acceptance evidence is required for lifecycle preparation")
    try:
        observed_now = now or datetime.now(timezone.utc)
        verified_at = datetime.fromisoformat(native["verified_at"])
        second_at = datetime.fromisoformat(second["verified_at"])
        if not second_at <= verified_at <= observed_now or (observed_now - verified_at).total_seconds() > 3600:
            raise ValueError("Native evidence outside the verified interval")
    except (KeyError, TypeError, ValueError):
        raise ValueError("Native acceptance timestamp must follow both parity checks and be recent") from None
    if native.get("sha256") != canonical_digest({k: v for k, v in native.items() if k != "sha256"}):
        raise ValueError("Native acceptance receipt checksum mismatch")
    selection = [f"{second['catalog']}.{second['live_schema']}.bronze_{stream}" for stream in STREAMS]
    selected = native.get("selected_update", {})
    validate_update_evidence(selected, LEGACY_PIPELINE_ID, second["legacy_update_id"], selection)
    if (selected.get("state") != "COMPLETED"
            or native.get("selected_flow_names") != sorted(selection)
            or native.get("retained_legacy_state_before") != native.get("retained_legacy_state_after")):
        raise ValueError("Native selection must prove the four Bronze flows and unchanged retained Silver state")
    alias = f"{second['catalog']}.{second['candidate_schema']}.bronze_vitals"
    if not isinstance(existing_candidate_names, list) or any(not isinstance(v, str) for v in existing_candidate_names):
        raise ValueError("Missing candidate alias collision inventory")
    namespace = f"{second['catalog']}.{second['candidate_schema']}.".casefold()
    folded_names = [name.casefold() for name in existing_candidate_names]
    if any(not name.startswith(namespace) for name in folded_names) or len(set(folded_names)) != len(folded_names):
        raise ValueError("Candidate alias inventory has foreign or duplicate relation names")
    if alias.casefold() in folded_names:
        raise ValueError("Candidate Bronze-vitals alias already exists; inspect it without replacing it")
    source_name = f"{second['catalog']}.{second['live_schema']}.bronze_vitals"
    if table_identity(bronze_vitals, source_name) != second["source_table_ids"]["vitals"]:
        raise ValueError("ML alias source is not the retained Bronze table")
    routes = []
    for change in cutover["changes"]:
        prefix = f"ALTER VIEW {change['view']} AS "
        if not change["apply_sql"].startswith(prefix):
            raise ValueError("Invalid controlled view definition")
        table = {"table_type": "VIEW", "full_name": change["view"], "table_id": change["table_id"],
                 "owner": change["owner"], "columns": change["columns"],
                 "view_definition": change["apply_sql"][len(prefix):]}
        routes.append(consumer_fingerprint(table, {"privilege_assignments": change["grants"]}))
    contract = {"format_version": 1, "job_id": BOUND_JOB_ID, "legacy_pipeline_id": LEGACY_PIPELINE_ID,
                "candidate_pipeline_id": second["candidate_pipeline_id"], "catalog": second["catalog"],
                "legacy_schema": second["live_schema"], "candidate_schema": second["candidate_schema"],
                "silver_schema": second["live_silver_schema"], "gold_schema": cutover["gold_schema"],
                "source_table_ids": second["source_table_ids"], "pipeline_spec_sha256": second["pipeline_spec_sha256"],
                "retained_legacy_state": native["retained_legacy_state_after"], "consumer_routes": routes,
                "candidate_outputs": {name: value for name, value in second["output_snapshots"].items()
                                      if name.startswith(f"{second['catalog']}.{second['candidate_schema']}." )},
                "reviewed_source_sha256": reviewed_source_manifest(), "deployed_sources": native["deployed_sources"],
                "runtime_module_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    before, proposed = copy.deepcopy(job["settings"]), copy.deepcopy(job["settings"])
    expected_dependencies = {
        "generate_sample_events": set(), "refresh_lakehouse": {"generate_sample_events"},
        "create_presentation_views": {"refresh_lakehouse"},
        "create_policy_docs": {"create_presentation_views"},
        "train_triage_model": {"create_presentation_views"},
        "validate_project": {"create_policy_docs", "train_triage_model"},
        "maintenance": {"validate_project"},
    }
    if type(before.get("max_concurrent_runs")) is not int or before["max_concurrent_runs"] != 1:
        raise ValueError("Bounded lifecycle requires the original serialized job")
    for task in before["tasks"]:
        dependencies = task.get("depends_on", [])
        if (not isinstance(dependencies, list)
                or any(not isinstance(item, dict) or set(item) != {"task_key"} for item in dependencies)
                or len(dependencies) != len(expected_dependencies[task["task_key"]])
                or {item["task_key"] for item in dependencies} != expected_dependencies[task["task_key"]]
                or task.get("run_if", "ALL_SUCCESS") != "ALL_SUCCESS"
                or task.get("disabled", False) is not False):
            raise ValueError("The original success-dependent seven-task graph must remain intact")
    if any(item.get("name") in {"pipeline_schema", "bounded_state_contract", "bounded_job_run_id", "verified_consumer_retention"}
           for item in before.get("parameters", [])):
        raise ValueError("Job-level overrides would invalidate task-specific migration routing")
    tasks = {task["task_key"]: task for task in proposed["tasks"]}
    tasks["refresh_lakehouse"]["pipeline_task"]["refresh_selection"] = selection
    # A lost update acknowledgement must require journal reconciliation, not an
    # automatic notebook retry that could submit another candidate update.
    tasks["create_presentation_views"]["max_retries"] = 0
    tasks["create_presentation_views"]["retry_on_timeout"] = False
    tasks["train_triage_model"]["notebook_task"]["base_parameters"]["pipeline_schema"] = second["candidate_schema"]
    tasks["maintenance"]["notebook_task"]["base_parameters"]["verified_consumer_retention"] = "false"
    # OPTIMIZE also advances a retained legacy Delta version. Keep this seventh
    # task defined but paused for the lifecycle; the exact inverse restores it.
    tasks["maintenance"]["disabled"] = True
    tasks["create_presentation_views"]["notebook_task"]["base_parameters"]["bounded_job_run_id"] = "{{job.run_id}}"
    contract["job_settings_sha256"] = job_settings_fingerprint(proposed)
    contract["sha256"] = canonical_digest(contract)
    validate_contract(contract)
    binding = json.dumps(contract, separators=(",", ":"), allow_nan=False)
    if len(binding.encode("utf-8")) > 65536:
        raise ValueError("Lifecycle binding exceeds the bounded notebook contract reader")
    tasks["create_presentation_views"]["notebook_task"]["base_parameters"]["bounded_state_contract"] = binding
    if any(task["notebook_task"]["base_parameters"].get("bounded_state_contract")
           for task in before["tasks"] if "notebook_task" in task):
        raise ValueError("The original job already has a lifecycle binding")
    result = {"format_version": 1, "state": "PREPARED_INACTIVE_REQUIRES_APPROVAL",
              "prepared_at": (now or datetime.now(timezone.utc)).isoformat(),
              "job_id": BOUND_JOB_ID, "cutover_sha256": cutover["artifact_sha256"],
              "native_acceptance_sha256": native["sha256"], "contract": contract,
              "apply_job_settings": {"job_id": int(BOUND_JOB_ID), "new_settings": proposed},
              "inverse_job_settings": {"job_id": int(BOUND_JOB_ID), "new_settings": before},
              "alias_sql": f"CREATE VIEW {alias} AS {alias_definition(second['catalog'], second['live_schema'], column_contract(bronze_vitals))}",
              "apply_views": [item["apply_sql"] for item in cutover["changes"]],
              "inverse_views": [item["rollback_sql"] for item in reversed(cutover["changes"])],
              "rollback_requirements": [
                  "Keep the bound job paused; stop all candidate/legacy/presentation writers.",
                  "Refresh original legacy pipeline incrementally, without a full refresh or checkpoint reset, against frozen retained Bronze.",
                  "Require fresh complete legacy/candidate parity before restoring consumers; a stale or late-recovery mismatch blocks rollback.",
                  "Verify every consumer identity/owner/grant/schema before and after the captured inverse ALTER VIEW.",
                  "Restore the exact inverse job settings while still paused; resume the original schedule only after separate approval.",
                  "Retain the unused isolated Bronze-vitals alias, candidate outputs and all checkpoints; no DROP or deletion is part of rollback.",
              ]}
    result["sha256"] = canonical_digest(result)
    return result


def single_update_post(client, pipeline_id, payload, *, post=None):
    """Avoid SDK retry decorators for a non-idempotent update submission."""
    from urllib.parse import urlsplit
    if post is None:
        import requests
        post = requests.post  # The default Requests adapter does not retry a POST.
    host = client.config.host.rstrip("/")
    url = urlsplit(host)
    if (url.scheme != "https" or not url.hostname or url.username or url.password
            or url.netloc != url.hostname or "?" in host or "#" in host or url.path
            or not isinstance(pipeline_id, str) or not UUID.fullmatch(pipeline_id)
            or not isinstance(payload, dict) or set(payload) != {"full_refresh", "refresh_selection"}
            or payload["full_refresh"] is not False):
        raise ValueError("Invalid single-attempt update destination or request")
    validate_refresh_selection(payload["refresh_selection"])
    try:
        response = post(host + "/api/2.0/pipelines/" + pipeline_id + "/updates",
                        json=payload, headers=client.config.authenticate(), timeout=(10, 45), allow_redirects=False)
        if response.status_code != 200:
            raise RuntimeError("Update request did not return a successful acknowledgement")
        value = response.json()
        if not isinstance(value, dict):
            raise RuntimeError("Update acknowledgement is not an object")
        return value
    except Exception:
        raise RuntimeError("Single-attempt update acknowledgement unavailable; reconcile the submission journal") from None


def sdk_cli(client):
    """Narrow adapter for the documented WorkspaceClient API; no credential logging."""
    from urllib.parse import quote
    def invoke(*command, payload=None):
        if command[:2] == ("api", "get"):
            return client.api_client.do("GET", command[2])
        group, action, identity, *extra = command
        if group == "tables" and action == "get":
            path = "/api/2.1/unity-catalog/tables/" + quote(identity, safe="")
        elif group == "jobs" and action == "get":
            path = "/api/2.2/jobs/get?job_id=" + quote(identity, safe="")
        elif group == "grants" and action == "get" and identity == "table" and len(extra) == 1:
            path = "/api/2.1/unity-catalog/permissions/table/" + quote(extra[0], safe="")
        elif group == "pipelines" and action in {"get", "list-updates", "get-update", "start-update"}:
            path = "/api/2.0/pipelines/" + identity
            if action == "list-updates":
                path += "/updates?max_results=1"
            elif action == "get-update":
                path += "/updates/" + extra[0]
            elif action == "start-update":
                return single_update_post(client, identity, payload)
        else:
            raise ValueError("Unsupported bounded-state SDK operation")
        return client.api_client.do("GET", path)
    return invoke
