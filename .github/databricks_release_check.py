"""Validate the Free Edition bundle plan and verify the deployed resource bindings."""

import hashlib
import json
import math
import os
import re
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener


# The live resources adopted by the GitHub Actions target.
PROTECTED_RESOURCES = {
    "jobs.careflow360_job": ("job_id", "484367296292508"),
    "pipelines.hospital_pipeline": ("pipeline_id", "dde7c33b-8715-4666-8f6b-ad2af0848966"),
    "schemas.bronze_schema": ("full_name", "workspace.careflow360_bronze"),
    "schemas.gold_schema": ("full_name", "workspace.careflow360_gold"),
    "schemas.pipeline_schema": ("full_name", "workspace.careflow360"),
    "schemas.silver_schema": ("full_name", "workspace.careflow360_silver"),
    "volumes.landing_volume": ("full_name", "workspace.careflow360.landing"),
    "experiments.triage_experiment": ("experiment_id", "1064656254159989"),
}
CAREFLOW_JOB_DEADLINE_SECONDS = 3000
CAREFLOW_ATTEMPT_ENVELOPE_SECONDS = 6000


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def check_authentication():
    host = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
    token = os.environ.get("DATABRICKS_TOKEN")
    if host != "https://dbc-11dcf304-ed66.cloud.databricks.com":
        sys.exit("DATABRICKS_HOST must identify the workspace that owns the protected resources.")
    if not token:
        sys.exit("Set DATABRICKS_TOKEN in the databricks-free GitHub environment.")
    request = Request(
        host + "/api/2.1/jobs/list?limit=1",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
    )
    try:
        with build_opener(NoRedirect()).open(request, timeout=15) as response:
            limit = 1024 * 1024
            raw = response.read(limit + 1)
            if response.status != 200 or len(raw) > limit:
                sys.exit("Databricks Jobs API returned an unexpected authentication response.")
            evidence = parse_release_json(raw.decode("utf-8"))
            jobs = evidence.get("jobs")
            if (not isinstance(jobs, list) or len(jobs) > 1
                    or any(not isinstance(job, dict) or type(job.get("job_id")) is not int
                           or not 0 < job["job_id"] < 2**63 for job in jobs)
                    or ("has_more" in evidence and type(evidence["has_more"]) is not bool)
                    or not jobs and evidence.get("has_more")
                    or not isinstance(evidence.get("next_page_token", ""), str)
                    or "error_code" in evidence or evidence.get("error") is not None):
                sys.exit("Databricks Jobs API returned an unexpected authentication response.")
    except HTTPError as error:
        sys.exit(f"Databricks Jobs API authentication probe failed with HTTP {error.code}.")
    except (URLError, OSError, ValueError):
        sys.exit("Databricks Jobs API authentication probe failed to return valid JSON.")
    print("Read-only Databricks Jobs API authentication verified.")


def check_single_writer(settings, resource):
    runs = settings.get("max_concurrent_runs")
    if type(runs) is not int or runs != 1:
        sys.exit(f"Protected project job must retain exactly one concurrent run: {resource}")


def check_pipeline_execution(settings, resource):
    if not isinstance(settings, dict):
        sys.exit(f"Missing protected pipeline settings: {resource}")
    if (settings.get("serverless") is not True or settings.get("continuous") is not False
            or settings.get("clusters")):
        sys.exit(f"Free Edition pipeline must be triggered and serverless: {resource}")
    if settings.get("channel", "CURRENT") != "CURRENT":
        sys.exit(f"Protected pipeline must use the CURRENT runtime channel: {resource}")


def check_compatibility(config):
    resources = config["resources"]
    if any(resources.get(key) for key in ("warehouses", "sql_warehouses")):
        sys.exit("This Free Edition bundle reuses its existing SQL warehouse.")
    if resources.get("clusters"):
        sys.exit("This Free Edition bundle cannot provision classic clusters.")

    compute_keys = {"existing_cluster_id", "new_cluster", "job_cluster_key", "cluster_id"}
    for key, job in resources["jobs"].items():
        if f"jobs.{key}" in PROTECTED_RESOURCES:
            check_single_writer(job, f"jobs.{key}")
            check_job_timeouts(job, job, f"jobs.{key}")
        tasks = job["tasks"]
        loop_tasks = [task["for_each_task"]["task"] for task in tasks if "for_each_task" in task]
        if job.get("job_clusters") or any(
            compute_keys.intersection(task) for task in (*tasks, *loop_tasks)
        ):
            sys.exit(f"Free Edition job must use serverless compute: {key}")
        if key == "careflow360_job":
            trainer = next((task for task in tasks if task.get("task_key") == "train_triage_model"), {})
            parameters = trainer.get("notebook_task", {}).get("base_parameters", {})
            if (parameters.get("job_started_at_ms") != "{{job.start_time.timestamp_ms}}"
                    or "job_started_at" in parameters
                    or parameters.get("scoring_job_run_id") != "{{job.run_id}}"):
                sys.exit("CareFlow must bind training provenance to the Databricks job start and run ID.")
            revision = parameters.get("model_code_revision")
            source = Path(__file__).resolve().parents[1] / "src/notebooks/04_train_triage_model.py"
            if revision != hashlib.sha256(source.read_bytes()).hexdigest():
                sys.exit("CareFlow model revision must match its deployed notebook source.")
        environments = {}
        for item in job.get("environments", []):
            environment = item.get("environment_key")
            if (not isinstance(environment, str) or not environment.strip()
                    or environment in environments or not isinstance(item.get("spec"), dict)):
                sys.exit(f"Invalid or duplicate serverless environment declaration: {key}")
            environments[environment] = item["spec"]
        for task in (*tasks, *loop_tasks):
            if task.get("environment_key") and task["environment_key"] not in environments:
                sys.exit(f"Undefined serverless task environment: {key}")
        for environment, spec in environments.items():
            dependencies = spec.get("dependencies", [])
            if not isinstance(dependencies, list):
                sys.exit(f"Invalid serverless environment dependency list: {key}/{environment}")
            seen = set()
            for item in dependencies:
                if not isinstance(item, str) or not re.fullmatch(
                    r"[A-Za-z0-9_.-]+(?:\[[^\]]+\])?==[A-Za-z0-9_.!+-]+", item
                ):
                    sys.exit(f"Unpinned serverless environment dependency: {key}/{environment}")
                package = re.sub(r"[-_.]+", "-", item.split("==", 1)[0].split("[", 1)[0]).lower()
                if package in seen:
                    sys.exit(f"Duplicate serverless environment dependency: {key}/{environment}")
                seen.add(package)

    for key, pipeline in resources.get("pipelines", {}).items():
        check_pipeline_execution(pipeline, key)


def check_plan(plan):
    entries = plan.get("plan")
    if type(plan.get("plan_version")) is not int or plan["plan_version"] != 3 or plan.get("cli_version") != "1.32.0":
        sys.exit("Unexpected Databricks deployment plan format or CLI version.")
    if not isinstance(entries, dict) or not entries:
        sys.exit("Databricks returned an empty or invalid deployment plan.")

    for resource, entry in entries.items():
        if not isinstance(entry, dict):
            sys.exit(f"Invalid Databricks deployment plan entry: {resource}")
        # Plan v3 replaces update_id with flags on resources and field changes.
        # Only an absent flag or JSON false is safe (0 compares equal to False).
        if entry.get("changes_id", False) is not False:
            sys.exit(f"Review required for deployment changes_id on {resource}.")
        changes = entry.get("changes", {})
        if not isinstance(changes, dict):
            sys.exit(f"Invalid deployment changes on {resource}.")
        for change in changes.values():
            if not isinstance(change, dict) or change.get("action") not in (
                "skip", "update", "create", "recreate", "delete"
            ):
                sys.exit(f"Invalid deployment change descriptor on {resource}.")
            if change.get("changes_id", False) is not False:
                sys.exit(f"Review required for field changes_id on {resource}.")
        for state_name in ("remote_state", "new_state"):
            state = entry.get(state_name)
            if state is not None and not isinstance(state, dict):
                sys.exit(f"Invalid Databricks deployment plan state: {resource}")

    for resource, (identity_key, identity) in PROTECTED_RESOURCES.items():
        # Another logical resource of the same kind must not compete for
        # the adopted identity, even if its own action looks harmless.
        kind = resource.split(".", 1)[0]
        for other, candidate in entries.items():
            if other == f"resources.{resource}" or not other.startswith(f"resources.{kind}."):
                continue
            for state in (candidate.get("remote_state"), (candidate.get("new_state") or {}).get("value")):
                if isinstance(state, dict) and str(state.get(identity_key)) == identity:
                    sys.exit(f"Conflicting protected resource binding for {resource} and {other}")
        entry = entries.get(f"resources.{resource}", {})
        actual = (entry.get("remote_state") or {}).get(identity_key)
        if type(actual) not in (str, int) or str(actual) != identity:
            sys.exit(f"Expected deployed resource binding is missing or changed: {resource}")
        action = entry.get("action")
        if action not in ("skip", "update"):
            sys.exit(f"Expected deployed resource requires separate review: {resource}")
        if action == "update":
            proposed = (entry.get("new_state") or {}).get("value")
            if isinstance(proposed, dict) and identity_key in proposed:
                proposed_identity = proposed[identity_key]
                if type(proposed_identity) not in (str, int) or str(proposed_identity) != identity:
                    sys.exit(f"Proposed deployment changes the protected resource binding: {resource}")
        if resource.startswith("pipelines."):
            settings = entry["remote_state"]
            if entry["action"] == "update":
                proposed = entry.get("new_state")
                settings = proposed.get("value") if isinstance(proposed, dict) else None
            check_pipeline_execution(settings, resource)

    for resource, entry in sorted(entries.items()):
        action = entry.get("action")
        if action != "skip" and resource.startswith(("resources.warehouses.", "resources.sql_warehouses.")):
            sys.exit(f"Additional SQL warehouse or warehouse mutation requires review: {resource}")
        if action != "skip" and resource.startswith("resources.clusters."):
            sys.exit(f"Classic compute mutation is not allowed in Free Edition: {resource}")
        if action not in ("skip", "create", "update"):
            sys.exit(f"Review required for deployment action on {resource}.")
        if action != "skip":
            print(f"{action} {resource}")


def databricks_get(kind, identity):
    identity_fields = {"jobs": "job_id", "pipelines": "pipeline_id", "apps": "name"}
    if kind not in identity_fields:
        sys.exit("Unknown protected resource type.")
    try:
        result = subprocess.run(
            ["databricks", kind, "get", identity, "-o", "json"],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        data = parse_release_json(result.stdout)
    except (subprocess.SubprocessError, OSError, ValueError):
        sys.exit(f"Read-only Databricks smoke check failed for {kind} {identity}.")
    if (not isinstance(data, dict) or type(data.get(identity_fields[kind])) not in (str, int)
            or str(data[identity_fields[kind]]) != str(identity)):
        sys.exit(f"Read-only Databricks response did not confirm the requested {kind} identity.")
    if ("error_code" in data or data.get("error") is not None
            or data.get("has_more", False) is not False
            or any(data.get(token) not in (None, "") for token in ("next_page_token", "prev_page_token"))):
        sys.exit(f"Databricks returned a failed or incomplete {kind} readback.")
    required = {"jobs": "settings", "pipelines": "spec"}.get(kind)
    if required and not isinstance(data.get(required), dict):
        sys.exit(f"Read-only Databricks response lacks valid {kind} configuration.")
    return data


def task_timing(task, resource):
    location = f"{resource}/{task['task_key']}"
    timeout = task.get("timeout_seconds")
    if type(timeout) is not int or timeout <= 0:
        sys.exit(f"Invalid task timeout: {location}")
    retries = task.get("max_retries", 0)
    interval = task.get("min_retry_interval_millis", 0)
    retry_on_timeout = task.get("retry_on_timeout", False)
    disable_auto_optimization = task.get("disable_auto_optimization", False)
    if (type(retries) is not int or retries < 0 or type(interval) is not int or interval < 0
            or type(retry_on_timeout) is not bool or type(disable_auto_optimization) is not bool):
        sys.exit(f"Invalid task retry metadata: {location}")
    return timeout, retries, interval, retry_on_timeout, disable_auto_optimization


def configured_job_budget(job, resource):
    """Calculate configured attempt costs. Serverless auto-retries may add attempts."""
    deadline = job.get("timeout_seconds")
    if type(deadline) is not int or deadline <= 0:
        sys.exit(f"Invalid job timeout: {resource}")
    tasks = job.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        sys.exit(f"Missing task timeout metadata: {resource}")

    timing, graph, costs = {}, {}, {}
    for task in tasks:
        key = task.get("task_key") if isinstance(task, dict) else None
        if not isinstance(key, str) or not key.strip() or key in timing:
            sys.exit(f"Invalid or duplicate task timeout metadata: {resource}")
        if any(field in task for field in ("for_each_task", "run_job_task", "condition_task")):
            sys.exit(f"Unsupported task shape for timeout validation: {resource}/{key}")
        timing[key] = task_timing(task, resource)
        timeout, retries, interval, _, _ = timing[key]
        # A non-timeout failure may happen immediately before the attempt deadline.
        costs[key] = timeout + retries * max(timeout, (interval + 999) // 1000)
        dependencies = task.get("depends_on", [])
        if (not isinstance(dependencies, list)
                or any(not isinstance(dep, dict) or set(dep) != {"task_key"}
                       or not isinstance(dep["task_key"], str) or not dep["task_key"].strip()
                       for dep in dependencies)):
            sys.exit(f"Invalid task dependency metadata: {resource}/{key}")
        parents = sorted(dep["task_key"] for dep in dependencies)
        if len(parents) != len(set(parents)):
            sys.exit(f"Duplicate task dependency: {resource}/{key}")
        run_if = task.get("run_if", "ALL_SUCCESS")
        if run_if not in ("ALL_SUCCESS", "AT_LEAST_ONE_SUCCESS", "NONE_FAILED", "ALL_DONE",
                          "AT_LEAST_ONE_FAILED", "ALL_FAILED"):
            sys.exit(f"Invalid task dependency condition: {resource}/{key}")
        graph[key] = (parents, run_if)

    for key, (parents, _) in graph.items():
        if any(parent not in graph for parent in parents):
            sys.exit(f"Unknown task dependency: {resource}/{key}")
    active, paths = set(), {}

    def calculate(key):
        if key in active:
            sys.exit(f"Task dependency cycle: {resource}/{key}")
        if key not in paths:
            active.add(key)
            duration, prefix = max((calculate(parent) for parent in graph[key][0]), default=(0, ()))
            paths[key] = (duration + costs[key], (*prefix, key))
            active.remove(key)
        return paths[key]

    envelope, critical_path = max(calculate(key) for key in graph)
    return {
        "job_deadline_seconds": deadline,
        "attempt_envelope_seconds": envelope,
        "critical_path": critical_path,
        "task_budget_seconds": costs,
        "task_timing": timing,
        "task_graph": graph,
        "auto_optimized_tasks": sorted(task["task_key"] for task in tasks
                                       if "notebook_task" in task and not task.get("disable_auto_optimization", False)),
    }


def check_job_timeouts(live, expected, resource):
    planned = configured_job_budget(expected, resource)
    actual = configured_job_budget(live, resource)
    if planned["job_deadline_seconds"] != actual["job_deadline_seconds"]:
        sys.exit(f"Changed job timeout: {resource}")
    if "max_concurrent_runs" in expected:
        check_single_writer(expected, resource)
        check_single_writer(live, resource)
    if "enabled" in expected.get("queue", {}) and live.get("queue", {}).get("enabled") is not expected["queue"]["enabled"]:
        sys.exit(f"Live job queue differs from the deployment target: {resource}")
    if set(planned["task_timing"]) != set(actual["task_timing"]):
        sys.exit(f"Live task timeout set differs from the deployment target: {resource}")
    if planned["task_graph"] != actual["task_graph"]:
        sys.exit(f"Live task dependencies differ from the deployment target: {resource}")
    for key, timing in planned["task_timing"].items():
        if actual["task_timing"][key] != timing:
            sys.exit(f"Live task timeout or retry policy differs from the deployment target: {resource}/{key}")
    if resource == "jobs.careflow360_job":
        deadline = planned["job_deadline_seconds"]
        envelope = planned["attempt_envelope_seconds"]
        if deadline > CAREFLOW_JOB_DEADLINE_SECONDS:
            sys.exit(f"Job timeout exceeds CareFlow's reviewed {CAREFLOW_JOB_DEADLINE_SECONDS}s deadline: {resource}")
        if envelope > CAREFLOW_ATTEMPT_ENVELOPE_SECONDS:
            sys.exit(f"Configured attempt envelope exceeds CareFlow's reviewed {CAREFLOW_ATTEMPT_ENVELOPE_SECONDS}s: {resource}")
        print(f"Verified {resource} deadline {deadline}s and configured attempt envelope {envelope}s. "
              f"Serverless auto-optimization is not disabled on {len(planned['auto_optimized_tasks'])} notebook tasks.")


NOTEBOOK_RESOURCE_NAME = re.compile(r"\$\{resources\.(schemas|volumes|experiments)\.([A-Za-z0-9_-]+)\.name\}")


def resolved_notebook_parameters(parameters, resources, mismatch):
    if (not isinstance(parameters, dict)
            or any(not isinstance(key, str) or not isinstance(value, str) for key, value in parameters.items())):
        mismatch()
    resolved = {}
    for key, value in parameters.items():
        if match := NOTEBOOK_RESOURCE_NAME.fullmatch(value):
            kind, resource = match.groups()
            name = resources.get(kind, {}).get(resource, {}).get("name")
            if not isinstance(name, str) or not name or "${" in name:
                mismatch()
            value = name
        resolved[key] = value
    return resolved


def check_job_environments(observed, expected, resource, *, saved_plan=False):
    """Compare the actual environment specification, not just its task reference."""
    label = "Saved plan" if saved_plan else "Live job"

    def mismatch():
        sys.exit(f"{label} task entry point differs (serverless environment) from the bundle target: {resource}")

    def index(job):
        declarations = job.get("environments", [])
        if not isinstance(declarations, list):
            mismatch()
        indexed = {}
        for declaration in declarations:
            if not isinstance(declaration, dict):
                mismatch()
            key = declaration.get("environment_key")
            spec = declaration.get("spec")
            if (not isinstance(key, str) or not key.strip() or key in indexed
                    or not isinstance(spec, dict)):
                mismatch()
            normalized = dict(spec)
            for field in ("dependencies", "java_dependencies"):
                values = normalized.get(field, [])
                if (not isinstance(values, list)
                        or any(not isinstance(value, str) or not value.strip() for value in values)
                        or len(values) != len(set(values))):
                    mismatch()
                # The supported pinned pip requirements are order-independent.
                # Java classpath order is retained.
                normalized[field] = sorted(values) if field == "dependencies" else list(values)
            client = normalized.pop("client", None)
            if client is not None:
                if (not isinstance(client, str) or not client
                        or normalized.get("environment_version", client) != client):
                    mismatch()
                normalized["environment_version"] = client
            for field in ("environment_version", "base_environment"):
                if field in normalized and (not isinstance(normalized[field], str) or not normalized[field]):
                    mismatch()
            indexed[key] = normalized
        for task in job.get("tasks", []):
            key = task.get("environment_key")
            if key is not None and (not isinstance(key, str) or key not in indexed):
                mismatch()
        return indexed

    if index(observed) != index(expected):
        mismatch()


def check_job_entrypoints(observed, expected, resource, *, saved_plan=False, resources=None):
    """The same task keys can point to different executable targets."""
    label = "Saved plan" if saved_plan else "Live job"

    def mismatch(task_key=None):
        location = f"{resource}/{task_key}" if task_key else resource
        sys.exit(f"{label} task entry point differs from the bundle target: {location}")

    def index_tasks(job):
        if not isinstance(job, dict) or not isinstance(job.get("tasks"), list) or not job["tasks"]:
            mismatch()
        tasks = {}
        for task in job["tasks"]:
            key = task.get("task_key") if isinstance(task, dict) else None
            if not isinstance(key, str) or not key or key in tasks:
                mismatch()
            tasks[key] = task
        return tasks

    def resolve_pipeline(pipeline_id, task_key):
        if not isinstance(pipeline_id, str) or not pipeline_id:
            mismatch(task_key)
        if pipeline_id.startswith("${"):
            match = re.fullmatch(r"\$\{resources\.(pipelines\.[A-Za-z0-9_-]+)\.id\}", pipeline_id)
            binding = PROTECTED_RESOURCES.get(match[1]) if match else None
            if not binding or binding[0] != "pipeline_id":
                mismatch(task_key)
            return binding[1]
        return pipeline_id

    def parameter_defaults(job):
        declarations = job.get("parameters", [])
        if not isinstance(declarations, list):
            mismatch()
        defaults = {}
        for item in declarations:
            if (not isinstance(item, dict) or set(item) != {"name", "default"}
                    or not isinstance(item["name"], str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*", item["name"])
                    or not isinstance(item["default"], str) or item["name"] in defaults):
                mismatch()
            defaults[item["name"]] = item["default"]
        return defaults

    def recipients(settings):
        # Jobs returns empty notification blocks even when none are configured.
        # Compare destinations by event, independent of recipient order.
        result = {}
        for channel in ("email_notifications", "webhook_notifications"):
            events = settings.get(channel, {})
            if not isinstance(events, dict):
                mismatch()
            for event, values in events.items():
                if not event.startswith("on_"):
                    continue
                if not isinstance(values, list):
                    mismatch()
                ids = [item.get("id") if channel == "webhook_notifications" and isinstance(item, dict)
                       else item if channel == "email_notifications" else None for item in values]
                if any(type(item) is not str or not item.strip() for item in ids):
                    mismatch()
                if ids:
                    result[channel, event] = sorted(ids)
        return result

    target_tasks, actual_tasks = index_tasks(expected), index_tasks(observed)
    # Compare configured run_as, not the service-derived run_as_user_name.
    if (any(observed.get(field) != expected.get(field) for field in ("run_as", "trigger", "continuous"))
            or recipients(observed) != recipients(expected)):
        mismatch()
    if (target_tasks.keys() != actual_tasks.keys()
            or parameter_defaults(observed) != parameter_defaults(expected)
            or any(job.get("job_clusters") or job.get("git_source") for job in (expected, observed))):
        mismatch()
    check_job_environments(observed, expected, resource, saved_plan=saved_plan)
    for key, target in target_tasks.items():
        actual = actual_tasks[key]
        if any(task.get("libraries") or any(task.get(field) is not None for field in
                                           ("existing_cluster_id", "new_cluster", "job_cluster_key", "cluster_id"))
               for task in (target, actual)):
            mismatch(key)
        if (type(target.get("disabled", False)) is not bool
                or actual.get("disabled", False) is not target.get("disabled", False)
                or recipients(actual) != recipients(target)):
            mismatch(key)
        kinds = {name for name in target if name.endswith("_task")}
        actual_kinds = {name for name in actual if name.endswith("_task")}
        if kinds != actual_kinds or len(kinds) != 1 or target.get("environment_key") != actual.get("environment_key"):
            mismatch(key)
        kind, = kinds
        target_entry, actual_entry = target[kind], actual[kind]
        if not isinstance(target_entry, dict) or not isinstance(actual_entry, dict):
            mismatch(key)
        if kind == "notebook_task":
            path = target_entry.get("notebook_path")
            raw_parameters = target_entry.get("base_parameters", {})
            target_parameters = resolved_notebook_parameters(raw_parameters, resources or {}, lambda: mismatch(key))
            actual_parameters = actual_entry.get("base_parameters", {})
            if saved_plan:
                # Updates can retain the exact bundle expression until apply.
                if (isinstance(actual_parameters, dict) and actual_parameters.keys() == raw_parameters.keys()
                        and all(actual_parameters[name] in (raw_parameters[name], target_parameters[name])
                                for name in raw_parameters)):
                    actual_parameters = target_parameters
            if (not isinstance(path, str) or not path or path != actual_entry.get("notebook_path")
                    or target_entry.get("source", "WORKSPACE") != actual_entry.get("source", "WORKSPACE")
                    or not isinstance(target_parameters, dict) or not isinstance(actual_parameters, dict)
                    or target_parameters != actual_parameters):
                mismatch(key)
        elif kind == "pipeline_task":
            target_id = resolve_pipeline(target_entry.get("pipeline_id"), key)
            actual_id = actual_entry.get("pipeline_id")
            if saved_plan:
                actual_id = resolve_pipeline(actual_id, key)
            target_refresh, actual_refresh = target_entry.get("full_refresh", False), actual_entry.get("full_refresh", False)
            comparable = set(target_entry) | set(actual_entry)
            comparable -= {"pipeline_id", "full_refresh"}
            if (actual_id != target_id or type(target_refresh) is not bool or actual_refresh is not target_refresh
                    or any(target_entry.get(field) != actual_entry.get(field) for field in comparable)):
                mismatch(key)
        else:
            mismatch(key)


def check_job_schedule(observed, expected, resource):
    actual_schedule = observed.get("schedule")
    target_schedule = expected.get("schedule")
    fields = ("pause_status", "quartz_cron_expression", "timezone_id")
    if (not isinstance(actual_schedule, dict) or not isinstance(target_schedule, dict)
            or any(not isinstance(target_schedule.get(field), str)
                   or not target_schedule[field]
                   or actual_schedule.get(field) != target_schedule[field] for field in fields)):
        sys.exit(f"Protected job schedule differs from the deployment target: {resource}")


def check_saved_job_entrypoints(plan, config):
    for resource in PROTECTED_RESOURCES:
        kind, key = resource.split(".", 1)
        if kind != "jobs":
            continue
        entry = plan["plan"][f"resources.{resource}"]
        observed = (entry.get("new_state") or {}).get("value") if entry["action"] == "update" else entry.get("remote_state")
        resources = config["resources"]
        check_job_entrypoints(observed, resources["jobs"][key], resource, saved_plan=True, resources=resources)
        check_job_schedule(observed, config["resources"]["jobs"][key], resource)
        check_job_timeouts(observed, config["resources"]["jobs"][key], resource)


def smoke_check(summary, config):
    resources = summary.get("resources")
    if not isinstance(resources, dict):
        sys.exit("Missing post-deployment resource bindings")
    for resource, (_, identity) in PROTECTED_RESOURCES.items():
        kind, key = resource.split(".", 1)
        entries = resources.get(kind)
        if (not isinstance(entries, dict)
                or any(not isinstance(item, dict) for item in entries.values())
                or [name for name, item in entries.items() if str(item.get("id")) == identity] != [key]):
            sys.exit(f"Missing or ambiguous post-deployment binding: {resource}")
    for resource, (_, identity) in PROTECTED_RESOURCES.items():
        kind, key = resource.split(".", 1)
        if kind == "jobs":
            live = databricks_get(kind, identity)
            settings = live["settings"]
            target = config["resources"]["jobs"][key]
            check_job_timeouts(settings, target, resource)
            check_job_entrypoints(settings, target, resource, resources=config["resources"])
            check_job_schedule(settings, target, resource)
        if kind == "pipelines":
            live = databricks_get(kind, identity)["spec"]
            check_pipeline_execution(live, resource)
        print(f"Verified {resource}")


def parse_release_json(raw):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key")
            result[key] = value
        return result

    def reject_constant(_):
        raise ValueError("Nonfinite JSON value")

    def finite_float(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("Nonfinite JSON value")
        return number

    try:
        result = json.loads(raw, object_pairs_hook=unique_object,
                            parse_constant=reject_constant, parse_float=finite_float)
    except RecursionError as exc:
        raise ValueError("Excessive JSON nesting") from exc
    if not isinstance(result, dict):
        raise ValueError("Release evidence must be a JSON object")
    def validate_depth(value, depth=0):
        if depth > 64:
            raise ValueError("Excessive JSON nesting")
        if isinstance(value, (list, dict)):
            for child in value.values() if isinstance(value, dict) else value:
                validate_depth(child, depth + 1)

    validate_depth(result)
    return result


def load_release_json(path, *, max_bytes=16 * 1024 * 1024):
    """Read a bounded saved plan, resolved configuration or release summary."""
    try:
        with Path(path).open("rb") as document:
            raw = document.read(max_bytes + 1)
        if len(raw) > max_bytes:
            raise ValueError("Oversized release evidence")
        return parse_release_json(raw.decode("utf-8"))
    except (OSError, UnicodeError, ValueError):
        sys.exit("Invalid or oversized Databricks release JSON evidence.")


if __name__ == "__main__":
    phase, *arguments = sys.argv[1:]
    if phase == "auth":
        check_authentication()
        sys.exit(0)
    path, *rest = arguments
    data = load_release_json(path)
    if phase == "plan":
        check_compatibility(data)
        plan = load_release_json(rest[0])
        check_plan(plan)
        check_saved_job_entrypoints(plan, data)
    elif phase == "smoke":
        smoke_check(data, load_release_json(rest[0]))
    else:
        sys.exit(f"Unknown deployment check: {phase}")
