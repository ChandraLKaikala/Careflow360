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
import sys

from verify_bounded_state_candidate import (
    BOUND_JOB_ID, LEGACY_PIPELINE_ID, OUTPUTS, STREAMS, canonical_digest, column,
    identifier, latest_completed_update, read_query, read_receipt, table_identity,
    output_snapshot, validate_pipeline_routing, validate_repeat,
)


def validate_bound_job(job, requested_job_id, candidate_pipeline_id, *, expected_presentation):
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
    if (not isinstance(schedule, dict) or schedule.get("pause_status") != "PAUSED"
            or schedule.get("quartz_cron_expression") != "0 0 2 * * ?" or schedule.get("timezone_id") != "UTC"):
        raise ValueError("Pause the existing 02:00 UTC schedule during the approved maintenance window first")
    tasks = settings.get("tasks")
    if not isinstance(tasks, list) or not tasks or any(not isinstance(task, dict) for task in tasks):
        raise ValueError("Missing bound job task evidence")
    keys = [task.get("task_key") for task in tasks]
    if any(not isinstance(key, str) or not key for key in keys) or len(set(keys)) != len(keys):
        raise ValueError("Invalid bound job task identities")
    if set(keys) != {"generate_sample_events", "refresh_lakehouse", "create_presentation_views",
                     "create_policy_docs", "train_triage_model", "validate_project", "maintenance"}:
        raise ValueError("The existing seven-task workflow must remain intact")
    pipelines = [task for task in tasks if "pipeline_task" in task]
    if (len(pipelines) != 1 or pipelines[0]["task_key"] != "refresh_lakehouse"
            or not isinstance(pipelines[0]["pipeline_task"], dict)
            or set(pipelines[0]["pipeline_task"]) != {"pipeline_id", "full_refresh"}
            or pipelines[0]["pipeline_task"].get("pipeline_id") != LEGACY_PIPELINE_ID
            or pipelines[0]["pipeline_task"].get("full_refresh") is not False):
        raise ValueError("Bound job no longer targets the expected legacy pipeline")
    if (not isinstance(expected_presentation, dict)
            or set(expected_presentation) != {"catalog", "pipeline_schema", "silver_schema", "gold_schema"}):
        raise ValueError("Complete expected presentation routing is required")
    for value in expected_presentation.values():
        identifier(value)
    presentation = next(task for task in tasks if task["task_key"] == "create_presentation_views")
    notebook = presentation.get("notebook_task")
    if (not isinstance(notebook, dict) or not isinstance(notebook.get("notebook_path"), str)
            or Path(notebook["notebook_path"]).name.removesuffix(".py") != "03_create_views"):
        raise ValueError("Presentation task no longer references the reviewed view notebook")
    parameters = notebook.get("base_parameters")
    if (not isinstance(parameters, dict)
            or any(parameters.get(key) != value for key, value in expected_presentation.items())):
        raise ValueError("Requested consumer routing differs from the bound presentation parameters")
    overrides = settings.get("parameters", [])
    if not isinstance(overrides, list) or any(not isinstance(item, dict) for item in overrides):
        raise ValueError("Ambiguous job parameter override evidence")
    relevant = [item for item in overrides if item.get("name") in expected_presentation]
    if (len({item["name"] for item in relevant}) != len(relevant)
            or any(item.get("default") != expected_presentation[item["name"]] for item in relevant)):
        raise ValueError("Job parameter overrides change the verified consumer routing")


def validate_generator_landing(job, configuration, catalog, schema):
    """The approved Bronze probe must read the existing generator's landing path."""
    task = next(task for task in job["settings"]["tasks"] if task["task_key"] == "generate_sample_events")
    notebook = task.get("notebook_task")
    parameters = notebook.get("base_parameters") if isinstance(notebook, dict) else None
    if (not isinstance(parameters, dict) or parameters.get("catalog") != catalog or parameters.get("schema") != schema
            or not isinstance(parameters.get("volume"), str)
            or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", parameters["volume"])
            or configuration.get("careflow.landing_volume", "landing") != parameters["volume"]):
        raise ValueError("Effective Bronze landing path differs from the bound generator routing")
    expected = {"catalog": catalog, "schema": schema, "volume": parameters["volume"]}
    overrides = [item for item in job["settings"].get("parameters", []) if item.get("name") in expected]
    if (len({item["name"] for item in overrides}) != len(overrides)
            or any(item.get("default") != expected[item["name"]] for item in overrides)):
        raise ValueError("Job parameter overrides change the verified generator landing path")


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
    # Compare conservative lexical tokens, not concatenated characters. Removing
    # all whitespace turns an alias such as `patient_ id` into `patient_id`.
    # Preserve quoted-identifier contents, strings and comment boundaries;
    # unfamiliar definitions require review rather than guessed equivalence.
    pattern = r"\s+|--[^\r\n]*|/\*[\s\S]*?\*/|'(?:''|[^'])*'|`(?:``|[^`])*`|[A-Za-z_][A-Za-z0-9_$]*|\d+(?:\.\d+)?|<=>|<=|>=|<>|!=|\S"
    result = []
    for match in re.finditer(pattern, sql.strip().removesuffix(";")):
        token = match.group()
        if token.isspace():
            continue
        if token.startswith("'") or token.startswith(("--", "/*")):
            result.append(("literal_or_comment", token))
        elif token.startswith("`"):
            name = token[1:-1].replace("``", "`")
            kind = "word" if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", name) else "quoted_identifier"
            result.append((kind, name.casefold()))
        else:
            kind = "word" if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", token) else "symbol"
            result.append((kind, token.casefold()))
    return tuple(result)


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


def validate_plan(plan, *, now=None):
    """Verify a draft offline; this never authorizes or executes its DDL."""
    if (not isinstance(plan, dict) or type(plan.get("format_version")) is not int
            or plan["format_version"] != 3 or plan.get("state") != "PREPARED_REQUIRES_LIVE_ACCEPTANCE"):
        raise ValueError("Unsupported or executed cutover artifact")
    digest = plan.get("artifact_sha256")
    if (not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
            or digest != canonical_digest({key: value for key, value in plan.items() if key != "artifact_sha256"})):
        raise ValueError("Cutover artifact checksum does not match")
    now = now or datetime.now(timezone.utc)
    try:
        prepared = datetime.fromisoformat(plan["prepared_at"])
        age = (now - prepared).total_seconds()
    except (KeyError, TypeError, ValueError):
        raise ValueError("Invalid preparation time") from None
    if not 0 <= age <= 3600:
        raise ValueError("Prepared artifact must be from the last hour")
    verifications = plan.get("verifications")
    if not isinstance(verifications, list) or len(verifications) != 2:
        raise ValueError("The plan requires both complete verification receipts")
    first, second = verifications
    validate_repeat(first, second, now=now)
    if prepared < datetime.fromisoformat(second["verified_at"]):
        raise ValueError("Preparation cannot precede verification")
    if plan.get("job_id") != BOUND_JOB_ID:
        raise ValueError("Prepared artifact does not target the existing bound job")
    for field in ("candidate_pipeline_id", "candidate_update_id", "legacy_pipeline_id", "legacy_update_id",
                  "source_versions", "source_table_ids", "output_snapshots"):
        if plan.get(field) != second[field]:
            raise ValueError("Prepared artifact changed the verified resource or snapshot identity")
    gold_schema = identifier(plan.get("gold_schema", ""))
    expected_routing = {"catalog": second["catalog"], "pipeline_schema": second["live_schema"],
                        "silver_schema": second["live_silver_schema"], "gold_schema": gold_schema}
    if (plan.get("presentation_binding") != expected_routing
            or not isinstance(plan.get("bound_job_settings_sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", plan["bound_job_settings_sha256"])):
        raise ValueError("Prepared artifact is missing the verified bound presentation routing")
    changes = plan.get("changes")
    if not isinstance(changes, list) or len(changes) != len(OUTPUTS) + 1:
        raise ValueError("Incomplete consumer cutover inventory")
    expected = []
    for name in (*OUTPUTS, "silver_patient_location_history"):
        layer, view_name = name.split("_", 1)
        schema = second["live_silver_schema"] if layer == "silver" else gold_schema
        history = name == "silver_patient_location_history"
        expected.append((f"{second['catalog']}.{schema}.{view_name}",
                         "silver_adt" if history else name,
                         canonical_location_definition if history else None))
    for change, (destination, source, factory) in zip(changes, expected):
        if not isinstance(change, dict):
            raise ValueError("Invalid consumer change")
        table = {"full_name": destination, "table_type": "VIEW",
                 "table_id": change.get("table_id"), "owner": change.get("owner"),
                 "columns": change.get("columns"), "view_definition": change.get("before_definition")}
        reviewed = consumer_change(
            table, {"privilege_assignments": change.get("grants")}, destination,
            f"{second['catalog']}.{second['candidate_schema']}.{source}",
            f"{second['catalog']}.{second['live_schema']}.{source}", definition_factory=factory,
        )
        if reviewed != change:
            raise ValueError("Consumer apply or inverse definition differs from the reviewed route")
    if (len({change["table_id"] for change in changes}) != len(changes)
            or plan.get("rollback_order") != [change["view"] for change in reversed(changes)]):
        raise ValueError("Consumer identities or inverse rollback order are ambiguous")
    return plan


def main():
    if sys.argv[1:2] == ["--verify-plan"]:
        parser = argparse.ArgumentParser(description="Verify a prepared local artifact without connecting to Databricks")
        parser.add_argument("--verify-plan", type=Path, required=True)
        args = parser.parse_args()
        validate_plan(read_receipt(args.verify_plan, max_bytes=1048576))
        print("Prepared artifact structure and integrity verified. Live revalidation and explicit cutover approval remain required.")
        return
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
        validate_bound_job(job, args.job_id, second["candidate_pipeline_id"], expected_presentation={
            "catalog": second["catalog"], "pipeline_schema": second["live_schema"],
            "silver_schema": second["live_silver_schema"], "gold_schema": args.gold_schema,
        })
        # The CLI's list-runs command flattens its paginated response to a list;
        # use the raw read endpoint so truncation/pagination remains visible.
        active = cli("api", "get", f"/api/2.2/jobs/runs/list?job_id={args.job_id}&active_only=true&limit=25")
        if (not isinstance(active, dict) or not isinstance(active.get("runs", []), list)
                or active.get("runs") or active.get("has_more") or active.get("next_page_token")):
            raise ValueError("The existing job must have no active runs")
        legacy_spec, legacy_update = latest_completed_update(cli, LEGACY_PIPELINE_ID)
        if (legacy_update != second["legacy_update_id"]
                or canonical_digest(legacy_spec) != second["pipeline_spec_sha256"]["legacy"]):
            raise ValueError("Production pipeline changed after parity verification")
        legacy_configuration = validate_pipeline_routing(legacy_spec, second["catalog"], second["live_schema"], "legacy", "")
        validate_generator_landing(job, legacy_configuration, second["catalog"], second["live_schema"])
        spec, candidate_update = latest_completed_update(cli, second["candidate_pipeline_id"])
        if (candidate_update != second["candidate_update_id"]
                or canonical_digest(spec) != second["pipeline_spec_sha256"]["candidate"]):
            raise ValueError("Candidate update or specification changed after parity verification")
        validate_pipeline_routing(spec, second["catalog"], second["candidate_schema"], "isolated_v2", second["live_schema"])
        for stream in STREAMS:
            name = f"{second['catalog']}.{second['live_schema']}.bronze_{stream}"
            if table_identity(cli("tables", "get", name), name) != second["source_table_ids"][stream]:
                raise ValueError("Physical Bronze table changed after parity verification")
            rows = read_query(cli, args.warehouse_id, "DESCRIBE HISTORY "
                              f"{name} LIMIT 1")
            if len(rows) != 1 or not rows[0] or str(rows[0][0]) != str(second["source_versions"][stream]):
                raise ValueError("Bronze inputs changed after parity verification")
        if output_snapshot(cli, lambda statement: read_query(cli, args.warehouse_id, statement), second) != second["output_snapshots"]:
            raise ValueError("Compared output snapshots changed after parity verification")
        return {"legacy_update_id": legacy_update, "job_settings_sha256": canonical_digest(job["settings"]),
                "presentation_binding": {"catalog": second["catalog"], "pipeline_schema": second["live_schema"],
                                         "silver_schema": second["live_silver_schema"], "gold_schema": args.gold_schema}}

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

    frozen_inputs = unchanged_inputs()
    changes = read_consumers()
    if unchanged_inputs() != frozen_inputs:
        raise ValueError("Production pipeline update or bound job settings changed during preparation")
    if read_consumers() != changes:
        raise ValueError("Consumer identity, owner, grants, schema or definition changed during preparation")
    validate_repeat(first, second)
    plan = {
        "format_version": 3, "prepared_at": datetime.now(timezone.utc).isoformat(),
        "state": "PREPARED_REQUIRES_LIVE_ACCEPTANCE", "job_id": args.job_id,
        "candidate_pipeline_id": second["candidate_pipeline_id"],
        "candidate_update_id": second["candidate_update_id"],
        "legacy_pipeline_id": LEGACY_PIPELINE_ID,
        "legacy_update_id": frozen_inputs["legacy_update_id"],
        "bound_job_settings_sha256": frozen_inputs["job_settings_sha256"],
        "presentation_binding": frozen_inputs["presentation_binding"],
        "source_versions": second["source_versions"], "source_table_ids": second["source_table_ids"],
        "output_snapshots": second["output_snapshots"],
        "gold_schema": args.gold_schema, "verifications": [first, second], "changes": changes,
        "rollback_order": [item["view"] for item in reversed(changes)],
        "requirements": [
            "Keep legacy producers, checkpoints and captured consumer identities throughout cutover and rollback.",
            "Keep all ingestion, pipeline updates and presentation refreshes idle during the multi-view switch.",
            "Revalidate Bronze/output identities, stream Delta versions, owning pipeline updates, view definitions, owner and grants immediately before execution.",
            "Verify deployed Silver/Gold modules against the reviewed local source manifest; local hashes alone do not verify deployed code.",
            "Persist candidate refresh and consumer routing in the bound release before resuming scheduled writes.",
            "Compare view identity, owner, grants, schema and results after each ALTER VIEW; roll back on a failed check.",
            "A prepared plan is not a completed migration or evidence of a successful live rollback.",
        ],
    }
    plan["artifact_sha256"] = canonical_digest(plan)
    validate_plan(plan)
    descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(plan, output, indent=2)
        output.write("\n")
    print(f"Prepared {len(changes)} consumer changes and their inverse definitions. No views were changed.")


if __name__ == "__main__":
    main()
