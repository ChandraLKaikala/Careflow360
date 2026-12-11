"""Read verified candidate/consumer state and prepare reversible ALTER VIEW SQL.

This command performs only Databricks reads and creates a new local JSON plan.
It does not switch views, pause jobs, reset state, or authorize a live cutover.
Keep this operational artifact private: view owners/grants identify principals.
"""
import argparse
import ast
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import re

from verify_bounded_state_candidate import (
    OUTPUTS, STREAMS, column, identifier, read_query, validate_repeat,
)

BOUND_JOB_ID = "484367296292508"
LEGACY_PIPELINE_ID = "dde7c33b-8715-4666-8f6b-ad2af0848966"


def validate_bound_job(job, requested_job_id, candidate_pipeline_id):
    """An unrelated idle job cannot establish the production freeze."""
    if requested_job_id != BOUND_JOB_ID:
        raise ValueError("Cutover preparation is restricted to the existing bound ci job")
    if candidate_pipeline_id == LEGACY_PIPELINE_ID:
        raise ValueError("The isolated candidate must not reuse the production pipeline")
    if (not isinstance(job, dict) or type(job.get("job_id")) not in (str, int)
            or str(job["job_id"]) != BOUND_JOB_ID or not isinstance(job.get("settings"), dict)):
        raise ValueError("Job readback did not confirm the bound production identity")
    settings = job["settings"]
    schedule = settings.get("schedule")
    if not isinstance(schedule, dict) or schedule.get("pause_status") != "PAUSED":
        raise ValueError("Pause the existing scheduled job during the maintenance window first")
    tasks = settings.get("tasks")
    if not isinstance(tasks, list) or not tasks or any(not isinstance(task, dict) for task in tasks):
        raise ValueError("Missing bound job task evidence")
    keys = [task.get("task_key") for task in tasks]
    if any(not isinstance(key, str) or not key for key in keys) or len(set(keys)) != len(keys):
        raise ValueError("Invalid bound job task identities")
    pipelines = [task for task in tasks if "pipeline_task" in task]
    if (len(pipelines) != 1 or pipelines[0]["task_key"] != "refresh_lakehouse"
            or not isinstance(pipelines[0]["pipeline_task"], dict)
            or pipelines[0]["pipeline_task"].get("pipeline_id") != LEGACY_PIPELINE_ID):
        raise ValueError("Bound job no longer targets the expected legacy pipeline")


def latest_completed_update(cli, pipeline_id):
    """A paused job cannot prevent a direct Lakeflow update."""
    pipeline = cli("pipelines", "get", pipeline_id)
    if (not isinstance(pipeline, dict) or pipeline.get("pipeline_id") != pipeline_id
            or pipeline.get("state") != "IDLE" or not isinstance(pipeline.get("spec"), dict)):
        raise ValueError("Pipeline readback must confirm the expected idle pipeline")
    response = cli("pipelines", "list-updates", pipeline_id, "--max-results", "1")
    updates = response.get("updates") if isinstance(response, dict) else None
    if (not isinstance(updates, list) or len(updates) != 1 or not isinstance(updates[0], dict)
            or updates[0].get("state") != "COMPLETED" or updates[0].get("full_refresh") is not False
            or not isinstance(updates[0].get("update_id"), str) or not updates[0]["update_id"]):
        raise ValueError("Pipeline latest update must be completed and incremental")
    return pipeline["spec"], updates[0]["update_id"]


def read_receipt(path):
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate key in verification receipt")
            result[key] = value
        return result

    with path.open("rb") as source:
        contents = source.read(65537)
    if len(contents) > 65536:
        raise ValueError("Verification receipt exceeds 64 KiB")
    return json.loads(contents, object_pairs_hook=unique_pairs)


def normalized_grants(response):
    # The authenticated UC endpoint serializes an empty direct ACL as {}.
    if not isinstance(response, dict):
        raise ValueError("Missing consumer privilege evidence")
    assignments = response.get("privilege_assignments") if response else []
    if not isinstance(assignments, list):
        raise ValueError("Missing consumer privilege evidence")
    result = []
    for assignment in assignments:
        if (not isinstance(assignment, dict) or not isinstance(assignment.get("principal"), str)
                or not assignment["principal"] or not isinstance(assignment.get("privileges"), list)
                or any(not isinstance(privilege, str) or not privilege
                       for privilege in assignment["privileges"])):
            raise ValueError("Invalid consumer privilege evidence")
        result.append({"principal": assignment["principal"],
                       "privileges": sorted(set(assignment["privileges"]))})
    if len({item["principal"] for item in result}) != len(result):
        raise ValueError("Duplicate consumer privilege principals")
    return sorted(result, key=lambda item: item["principal"])


def canonical_location_definition(source):
    # Load only the pure SQL factory used by the presentation notebook. Never
    # execute its top-level widget, schema or view mutations while preparing.
    path = Path(__file__).resolve().parents[1] / "src/notebooks/03_create_views.py"
    function = next(node for node in ast.parse(path.read_text(encoding="utf-8")).body
                    if getattr(node, "name", None) == "deterministic_location_history_sql")
    scope = {}
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(path), "exec"), scope)
    return scope[function.name](source)


def normalized_definition(sql):
    # SQL keywords/identifiers are case-insensitive here; string literals are
    # not. Keep literal whitespace, case and escaped quotes exactly intact.
    parts = re.split(r"('(?:''|[^'])*')", sql.strip().rstrip(";"))
    return "".join(part if index % 2 else re.sub(r"\s+", "", part.replace("`", "")).casefold()
                   for index, part in enumerate(parts))


def consumer_change(table, grants, destination, producer, current_producer, *, definition_factory=None):
    """Preserve the existing view identity, explicit schema, owner and grants."""
    if (table.get("full_name") != destination or table.get("table_type") != "VIEW"
            or not isinstance(table.get("table_id"), str) or not table["table_id"]
            or not isinstance(table.get("owner"), str) or not table["owner"]
            or not isinstance(table.get("view_definition"), str) or not table["view_definition"].strip()):
        raise ValueError("Consumer must be an existing view with identity and rollback definition")
    columns = table.get("columns")
    if not isinstance(columns, list) or not columns:
        raise ValueError("Consumer schema is missing")
    names = [item.get("name") for item in columns if isinstance(item, dict)]
    if len(names) != len(columns) or any(not isinstance(name, str) or not name for name in names):
        raise ValueError("Consumer column evidence is invalid")
    if len({name.casefold() for name in names}) != len(names):
        raise ValueError("Ambiguous consumer column names")
    for name in destination.split(".") + producer.split(".") + current_producer.split("."):
        identifier(name)
    if any(len(name.split(".")) != 3 for name in (destination, producer, current_producer)):
        raise ValueError("Consumer and producer names must be fully qualified")
    fields = ", ".join(map(column, names))
    definition_factory = definition_factory or (lambda source: f"SELECT {fields} FROM {source}")
    expected = definition_factory(current_producer)
    if normalized_definition(table["view_definition"]) != normalized_definition(expected):
        raise ValueError("Consumer definition differs from the reviewed source; investigate before preparing")
    return {
        "view": destination, "table_id": table["table_id"], "owner": table["owner"],
        "grants": normalized_grants(grants), "columns": columns,
        "before_definition": table["view_definition"],
        "apply_sql": f"ALTER VIEW {destination} AS {definition_factory(producer)}",
        "rollback_sql": f"ALTER VIEW {destination} AS {table['view_definition']}",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", default="databricks")
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--job-id", required=True, help="Existing bound daily job; it must be paused and idle")
    parser.add_argument("--first-verification", type=Path, required=True)
    parser.add_argument("--second-verification", type=Path, required=True)
    parser.add_argument("--gold-schema", type=identifier, default="careflow360_gold")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.job_id != BOUND_JOB_ID:
        parser.error(f"Use the existing bound ci job ID {BOUND_JOB_ID}")
    first = read_receipt(args.first_verification)
    second = read_receipt(args.second_verification)
    validate_repeat(first, second)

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
            raise RuntimeError("Databricks cutover preparation read failed") from None

    def unchanged_inputs():
        job = cli("jobs", "get", args.job_id)
        validate_bound_job(job, args.job_id, second["candidate_pipeline_id"])
        # The CLI's list-runs command flattens its paginated response to a list;
        # use the raw read endpoint so truncation/pagination remains visible.
        active = cli("api", "get", f"/api/2.2/jobs/runs/list?job_id={args.job_id}&active_only=true&limit=25")
        if (not isinstance(active, dict) or not isinstance(active.get("runs", []), list)
                or active.get("runs") or active.get("has_more") or active.get("next_page_token")):
            raise ValueError("The existing job must have no active runs")
        legacy_spec, legacy_update = latest_completed_update(cli, LEGACY_PIPELINE_ID)
        legacy_configuration = legacy_spec.get("configuration", {})
        if (legacy_spec.get("catalog") != second["catalog"] or legacy_spec.get("schema") != second["live_schema"]
                or legacy_configuration.get("careflow.streaming_state_profile", "legacy") != "legacy"
                or legacy_configuration.get("careflow.bronze_source_schema")):
            raise ValueError("Production pipeline configuration changed")
        spec, candidate_update = latest_completed_update(cli, second["candidate_pipeline_id"])
        if candidate_update != second["candidate_update_id"]:
            raise ValueError("Candidate update changed after parity verification")
        configuration = spec.get("configuration", {})
        if (spec.get("catalog") != second["catalog"] or spec.get("schema") != second["candidate_schema"]
                or configuration.get("careflow.streaming_state_profile") != "isolated_v2"
                or configuration.get("careflow.bronze_source_schema") != second["live_schema"]):
            raise ValueError("Candidate pipeline configuration changed")
        for stream in STREAMS:
            rows = read_query(cli, args.warehouse_id, "DESCRIBE HISTORY "
                              f"{second['catalog']}.{second['live_schema']}.bronze_{stream} LIMIT 1")
            if len(rows) != 1 or not rows[0] or str(rows[0][0]) != str(second["source_versions"][stream]):
                raise ValueError("Bronze inputs changed after parity verification")
        return legacy_update

    def read_consumers():
        changes = []
        for output in OUTPUTS:
            layer, view_name = output.split("_", 1)
            schema = second["live_silver_schema"] if layer == "silver" else args.gold_schema
            destination = f"{second['catalog']}.{schema}.{view_name}"
            producer = f"{second['catalog']}.{second['candidate_schema']}.{output}"
            current_producer = f"{second['catalog']}.{second['live_schema']}.{output}"
            changes.append(consumer_change(cli("tables", "get", destination),
                                           cli("grants", "get", "table", destination),
                                           destination, producer, current_producer))
        # The canonical location-history view reads deterministic Silver ADT and has
        # timestamp endpoints. Require the exact reviewed SQL semantics and capture
        # the original inverse; never rewrite an arbitrary view definition by text.
        history = f"{second['catalog']}.{second['live_silver_schema']}.patient_location_history"
        table = cli("tables", "get", history)
        old_source = f"{second['catalog']}.{second['live_schema']}.silver_adt"
        new_source = f"{second['catalog']}.{second['candidate_schema']}.silver_adt"
        change = consumer_change(table, cli("grants", "get", "table", history), history,
                                 new_source, old_source, definition_factory=canonical_location_definition)
        changes.append(change)
        return changes

    legacy_update = unchanged_inputs()
    changes = read_consumers()
    if unchanged_inputs() != legacy_update:
        raise ValueError("Production pipeline update changed during preparation")
    if read_consumers() != changes:
        raise ValueError("Consumer identity, owner, grants, schema or definition changed during preparation")
    validate_repeat(first, second)
    plan = {
        "format_version": 1, "prepared_at": datetime.now(timezone.utc).isoformat(),
        "state": "PREPARED_REQUIRES_LIVE_ACCEPTANCE", "job_id": args.job_id,
        "candidate_pipeline_id": second["candidate_pipeline_id"],
        "candidate_update_id": second["candidate_update_id"],
        "legacy_update_id": legacy_update,
        "source_versions": second["source_versions"], "changes": changes,
        "rollback_order": [item["view"] for item in reversed(changes)],
        "requirements": [
            "Keep legacy producers, checkpoints and captured consumer identities throughout cutover and rollback.",
            "Keep all ingestion, pipeline updates and presentation refreshes idle during the multi-view switch.",
            "Revalidate source snapshots, candidate update, view definitions, owner and grants immediately before execution.",
            "Persist candidate refresh and consumer routing in the bound release before resuming scheduled writes.",
            "Compare view identity, owner, grants, schema and results after each ALTER VIEW; roll back on a failed check.",
            "A prepared plan is not a completed migration or evidence of a successful live rollback.",
        ],
    }
    descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(plan, output, indent=2)
        output.write("\n")
    print(f"Prepared {len(changes)} consumer changes and their inverse definitions. No views were changed.")


if __name__ == "__main__":
    main()
