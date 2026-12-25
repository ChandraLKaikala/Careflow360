"""Generated metadata and transport failure tests; no native requests or DDL."""
import ast
import base64
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
import uuid

import yaml

from test_bounded_state_cutover_evidence import NOW, PRESENTATION, output_metadata, receipt

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import bounded_state_lifecycle as lifecycle
import prepare_bounded_state_cutover as cutover
import run_bounded_state_acceptance as acceptance
import verify_bounded_state_candidate as verifier


def fixture():
    settings = yaml.safe_load((ROOT / "resources/03_jobs.yml").read_text())["resources"]["jobs"]["careflow360_job"]
    replacements = {"${var.catalog}": "workspace", "${resources.pipelines.hospital_pipeline.id}": lifecycle.LEGACY_PIPELINE_ID,
                    "${resources.volumes.landing_volume.name}": "landing",
                    "${resources.schemas.pipeline_schema.name}": "careflow360",
                    "${resources.schemas.bronze_schema.name}": "careflow360_bronze",
                    "${resources.schemas.silver_schema.name}": "careflow360_silver",
                    "${resources.schemas.gold_schema.name}": "careflow360_gold"}
    text = json.dumps(settings)
    for old, new in replacements.items():
        text = text.replace(old, new)
    settings = json.loads(text)
    settings["schedule"]["pause_status"] = "PAUSED"
    for task in settings["tasks"]:
        if "notebook_task" in task:
            task["notebook_task"]["notebook_path"] = "/Workspace/Users/operator/reviewed/" + task["notebook_task"]["notebook_path"].removeprefix("../")
    job = {"job_id": int(lifecycle.BOUND_JOB_ID), "settings": settings}
    first, second = receipt(), receipt()
    second["verified_at"] = (NOW - timedelta(minutes=1)).isoformat()
    second["candidate_update_id"] = "33333333-3333-3333-3333-333333333333"
    changes = []
    for name in (*verifier.OUTPUTS, "silver_patient_location_history"):
        layer, short = name.split("_", 1)
        destination = f"workspace.careflow360_{layer}.{short}"
        history = name == "silver_patient_location_history"
        factory = cutover.canonical_location_definition if history else None
        source = "silver_adt" if history else name
        definition = factory(f"workspace.careflow360.{source}") if history else f"SELECT event_id FROM workspace.careflow360.{source}"
        table = {"full_name": destination, "table_type": "VIEW", "table_id": str(uuid.uuid5(uuid.NAMESPACE_URL, destination)),
                 "owner": "synthetic-owner", "columns": [{"name": "event_id", "type_text": "string"}],
                 "view_definition": definition}
        changes.append(cutover.consumer_change(table, {}, destination, f"workspace.careflow_probe_state_v2.{source}",
                                              f"workspace.careflow360.{source}", definition_factory=factory))
    plan = {"format_version": 3, "state": "PREPARED_REQUIRES_LIVE_ACCEPTANCE", "prepared_at": NOW.isoformat(),
            "verifications": [first, second], "job_id": lifecycle.BOUND_JOB_ID, "gold_schema": "careflow360_gold",
            "bound_job_settings_sha256": lifecycle.canonical_digest(settings), "presentation_binding": dict(PRESENTATION),
            "changes": changes, "rollback_order": [c["view"] for c in reversed(changes)]}
    for key in ("candidate_pipeline_id", "candidate_update_id", "legacy_pipeline_id", "legacy_update_id",
                "source_versions", "source_table_ids", "output_snapshots"):
        plan[key] = copy.deepcopy(second[key])
    plan["artifact_sha256"] = lifecycle.canonical_digest(plan)
    retained = {}
    for stream in (*verifier.STREAMS, "patient_location_history"):
        name = f"workspace.careflow360.silver_{stream}"
        table = output_metadata(name)
        retained[name] = {"table_id": table["table_id"], "version": 5,
                          "schema_sha256": lifecycle.canonical_digest(lifecycle.column_contract(table))}
    bindings = []
    for role, paths in (("legacy", ["src/pipelines/01_bronze.py", "src/pipelines/02_silver.py", "src/pipelines/03_gold.py"]),
                        ("candidate", ["src/pipelines/02_silver.py", "src/pipelines/03_gold.py"]),
                        ("presentation", ["src/notebooks/03_create_views.py"])):
        bindings += [{"role": role, "local_path": path, "workspace_path": f"/Workspace/Users/operator/{role}/{path}",
                      "format": "SOURCE" if role == "presentation" else "RAW",
                      "sha256": hashlib.sha256((ROOT / path).read_bytes()).hexdigest()} for path in paths]
    selection = [f"workspace.careflow360.bronze_{s}" for s in verifier.STREAMS]
    native = {"format_version": 1, "status": "PASS_NATIVE_PROTOCOL", "verified_at": NOW.isoformat(),
              "candidate_pipeline_id": second["candidate_pipeline_id"], "legacy_pipeline_id": lifecycle.LEGACY_PIPELINE_ID,
              "source_table_ids": second["source_table_ids"], "source_versions": second["source_versions"],
              "verification_digests": [lifecycle.canonical_digest(v) for v in (first, second)],
              "reviewed_source_sha256": verifier.reviewed_source_manifest(), "deployed_sources": bindings,
              "selected_update": {"pipeline_id": lifecycle.LEGACY_PIPELINE_ID, "update_id": second["legacy_update_id"],
                                  "state": "COMPLETED", "full_refresh": False, "refresh_selection": selection},
              "selected_flow_names": sorted(selection), "retained_legacy_state_before": retained,
              "retained_legacy_state_after": copy.deepcopy(retained)}
    native["sha256"] = lifecycle.canonical_digest(native)
    bronze = {"full_name": "workspace.careflow360.bronze_vitals", "table_id": second["source_table_ids"]["vitals"],
              "data_source_format": "DELTA", "columns": [{"name": "event_id", "type_text": "string"}]}
    return plan, native, job, bronze, []


class BoundedLifecycleTests(unittest.TestCase):
    def test_notebook_loads_verified_helper_bytes_instead_of_stale_cached_modules(self):
        node = next(n for n in ast.parse((ROOT / "src/notebooks/03_create_views.py").read_text()).body
                    if getattr(n, "name", None) == "load_bounded_runtime")
        scope = {}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "runtime_loader", "exec"), scope)
        contract = lifecycle.build_lifecycle_plan(*fixture(), now=NOW)["contract"]
        stale = SimpleNamespace(__file__="/unrelated/old.py", stale=True)
        with patch.dict(sys.modules, {"verify_bounded_state_candidate": stale,
                                      "prepare_bounded_state_cutover": stale, "bounded_state_lifecycle": stale}):
            loaded = scope["load_bounded_runtime"](contract, ROOT)
            self.assertFalse(hasattr(loaded, "stale"))
            self.assertEqual(loaded.validate_plan.__globals__["__file__"], str(ROOT / "scripts/prepare_bounded_state_cutover.py"))
            self.assertEqual(loaded.reviewed_source_manifest.__globals__["__file__"], str(ROOT / "scripts/verify_bounded_state_candidate.py"))
            loaded.validate_contract(contract)
        bad = copy.deepcopy(contract)
        next(item for item in bad["reviewed_source_sha256"] if item["path"].endswith("verify_bounded_state_candidate.py"))["sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "exact source"):
            scope["load_bounded_runtime"](bad, ROOT)

    def test_generated_settings_preserve_seven_tasks_models_landing_schedule_and_exact_inverse(self):
        inputs = fixture()
        plan = lifecycle.build_lifecycle_plan(*inputs, now=NOW)
        before = inputs[2]["settings"]
        proposed = plan["apply_job_settings"]["new_settings"]
        self.assertEqual(plan["inverse_job_settings"]["new_settings"], before)
        self.assertEqual(proposed["schedule"], before["schedule"])
        self.assertEqual(len(proposed["tasks"]), 7)
        self.assertEqual([t["task_key"] for t in proposed["tasks"]], [t["task_key"] for t in before["tasks"]])
        by_key = {t["task_key"]: t for t in proposed["tasks"]}
        old = {t["task_key"]: t for t in before["tasks"]}
        for key in ("generate_sample_events", "create_policy_docs", "validate_project"):
            self.assertEqual(by_key[key], old[key])
        self.assertEqual(by_key["refresh_lakehouse"]["pipeline_task"]["pipeline_id"], lifecycle.LEGACY_PIPELINE_ID)
        self.assertFalse(by_key["refresh_lakehouse"]["pipeline_task"]["full_refresh"])
        self.assertEqual(len(by_key["refresh_lakehouse"]["pipeline_task"]["refresh_selection"]), 4)
        self.assertEqual(by_key["create_presentation_views"]["max_retries"], 0)
        self.assertFalse(by_key["create_presentation_views"]["retry_on_timeout"])
        training = by_key["train_triage_model"]["notebook_task"]["base_parameters"]
        self.assertEqual(training["pipeline_schema"], "careflow_probe_state_v2")
        self.assertEqual(training["model_code_revision"], old["train_triage_model"]["notebook_task"]["base_parameters"]["model_code_revision"])
        self.assertEqual(by_key["maintenance"]["notebook_task"]["base_parameters"]["verified_consumer_retention"], "false")
        self.assertTrue(by_key["maintenance"]["disabled"])
        self.assertTrue(plan["alias_sql"].endswith("FROM workspace.careflow360.bronze_vitals"))
        self.assertEqual(plan["inverse_views"], [c["rollback_sql"] for c in reversed(inputs[0]["changes"])])
        self.assertNotIn("DROP", plan["alias_sql"] + " ".join(plan["inverse_views"]))
        self.assertLess(len(by_key["create_presentation_views"]["notebook_task"]["base_parameters"]["bounded_state_contract"]), 65536)

    def test_lifecycle_pauses_compaction_that_would_advance_frozen_legacy_versions(self):
        node = next(n for n in ast.parse((ROOT / "src/notebooks/10_maintenance.py").read_text()).body
                    if getattr(n, "name", None) == "maintain_tables")
        name = "workspace.careflow360.silver_adt"
        statements = []
        def sql(statement):
            statements.append(statement)
            return SimpleNamespace(collect=lambda: [])
        scope = {"TABLES": [name], "delta_detail": lambda _: ("generated-delta-identity", 32),
                 "consumer_retention_verified": False, "spark": SimpleNamespace(sql=sql),
                 "PIPELINE": "workspace.careflow360"}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "actual_maintenance", "exec"), scope)
        scope["maintain_tables"]()
        self.assertEqual(statements, [f"OPTIMIZE {name}"])
        plan = lifecycle.build_lifecycle_plan(*fixture(), now=NOW)
        proposed = next(t for t in plan["apply_job_settings"]["new_settings"]["tasks"] if t["task_key"] == "maintenance")
        inverse = next(t for t in plan["inverse_job_settings"]["new_settings"]["tasks"] if t["task_key"] == "maintenance")
        self.assertTrue(proposed["disabled"])
        self.assertNotIn("disabled", inverse)

    def test_concurrent_or_unsafely_ordered_job_cannot_prepare_a_lifecycle(self):
        for changed in ("concurrency", "dependencies", "failure_run"):
            with self.subTest(changed=changed):
                args = list(fixture())
                settings = args[2]["settings"]
                if changed == "concurrency":
                    settings["max_concurrent_runs"] = 2
                else:
                    task = next(t for t in settings["tasks"] if t["task_key"] == "train_triage_model")
                    if changed == "dependencies":
                        task["depends_on"] = [{"task_key": "refresh_lakehouse"}]
                    else:
                        task["run_if"] = "ALL_DONE"
                args[0]["bound_job_settings_sha256"] = lifecycle.canonical_digest(settings)
                args[0]["artifact_sha256"] = lifecycle.canonical_digest({k: v for k, v in args[0].items() if k != "artifact_sha256"})
                with self.assertRaises(ValueError):
                    lifecycle.build_lifecycle_plan(*args, now=NOW)

    def test_persistent_job_fingerprint_allows_approved_resume_but_rejects_other_routing_drift(self):
        plan = lifecycle.build_lifecycle_plan(*fixture(), now=NOW)
        job = {"job_id": int(lifecycle.BOUND_JOB_ID), "settings": copy.deepcopy(plan["apply_job_settings"]["new_settings"])}
        for paused in ("PAUSED", "UNPAUSED"):
            job["settings"]["schedule"]["pause_status"] = paused
            lifecycle.verify_bound_lifecycle_job(lambda *args: job, plan["contract"])
        for task_key, parameter, value in (("train_triage_model", "pipeline_schema", "careflow360"),
                                            ("maintenance", "verified_consumer_retention", "true"),
                                            ("validate_project", "schema", "different_landing")):
            with self.subTest(task=task_key):
                changed = copy.deepcopy(job)
                task = next(t for t in changed["settings"]["tasks"] if t["task_key"] == task_key)
                task["notebook_task"]["base_parameters"][parameter] = value
                with self.assertRaises(ValueError):
                    lifecycle.verify_bound_lifecycle_job(lambda *args: changed, plan["contract"])

    def test_run_now_overrides_cannot_bypass_persisted_task_routing(self):
        plan = lifecycle.build_lifecycle_plan(*fixture(), now=NOW)
        run = {"job_id": int(lifecycle.BOUND_JOB_ID), "run_id": 123, "attempt_number": 0,
               "state": {"life_cycle_state": "RUNNING"},
               "tasks": copy.deepcopy(plan["apply_job_settings"]["new_settings"]["tasks"])}
        job = {"job_id": int(lifecycle.BOUND_JOB_ID), "settings": plan["apply_job_settings"]["new_settings"]}
        def adapter(value):
            return lambda *args: job if args[:2] == ("jobs", "get") else value
        next(t for t in run["tasks"] if t["task_key"] == "refresh_lakehouse")["state"] = {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}
        next(t for t in run["tasks"] if t["task_key"] == "create_presentation_views").update(
            attempt_number=0, state={"life_cycle_state": "RUNNING"})
        lifecycle.verify_run_context(adapter(run), plan["contract"], "123")
        for extra in ({"overriding_parameters": {"notebook_params": {"pipeline_schema": "careflow360"}}},
                      {"job_parameters": [{"name": "pipeline_schema", "value": "careflow360"}]},
                      {"job_id": 456}, {"next_page_token": "more"}, {"tasks": run["tasks"][:-1]}):
            with self.subTest(extra=extra):
                with self.assertRaises(ValueError):
                    lifecycle.verify_run_context(adapter({**run, **extra}), plan["contract"], "123")

    def test_actual_run_task_snapshot_must_match_current_lifecycle_routes_and_retry_policy(self):
        plan = lifecycle.build_lifecycle_plan(*fixture(), now=NOW)
        job = {"job_id": int(lifecycle.BOUND_JOB_ID), "settings": plan["apply_job_settings"]["new_settings"]}
        original = {"job_id": int(lifecycle.BOUND_JOB_ID), "run_id": 123, "start_time": 1000, "attempt_number": 0,
                    "state": {"life_cycle_state": "RUNNING"},
                    "tasks": copy.deepcopy(job["settings"]["tasks"])}
        next(t for t in original["tasks"] if t["task_key"] == "refresh_lakehouse")["state"] = {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}
        next(t for t in original["tasks"] if t["task_key"] == "create_presentation_views").update(
            attempt_number=0, state={"life_cycle_state": "RUNNING"})
        for key, field, value in (("train_triage_model", "pipeline_schema", "careflow360"),
                                  ("maintenance", "verified_consumer_retention", "true"),
                                  ("maintenance", "disabled", False),
                                  ("maintenance", "disabled", 1),
                                  ("maintenance", "disabled", None),
                                  ("maintenance", "disabled", "true"),
                                  ("create_presentation_views", "max_retries", 1),
                                  ("create_presentation_views", "bounded_state_contract", "{}"),
                                  ("validate_project", "schema", "unrelated_landing")):
            with self.subTest(task=key, field=field):
                run = copy.deepcopy(original)
                task = next(t for t in run["tasks"] if t["task_key"] == key)
                if field in {"max_retries", "disabled"}:
                    task[field] = value
                else:
                    task["notebook_task"]["base_parameters"][field] = value
                with self.assertRaises(ValueError):
                    lifecycle.verify_run_context(lambda *args: job if args[:2] == ("jobs", "get") else run,
                                                 plan["contract"], "123")
        run = copy.deepcopy(original)
        for task in run["tasks"]:
            for key, value in task.get("notebook_task", {}).get("base_parameters", {}).items():
                if value == "{{job.run_id}}":
                    task["notebook_task"]["base_parameters"][key] = "123"
                elif value == "{{job.start_time.timestamp_ms}}":
                    task["notebook_task"]["base_parameters"][key] = "1000"
                elif value == "{{tasks.generate_sample_events.values.num_patients}}":
                    task["notebook_task"]["base_parameters"][key] = "100"
                    task["resolved_values"] = {"notebook_task": {"base_parameters": {key: "100"}}}
        lifecycle.verify_run_context(lambda *args: job if args[:2] == ("jobs", "get") else run,
                                     plan["contract"], "123")

    def test_persisted_contract_cannot_be_removed_replaced_or_ambiguously_encoded(self):
        plan = lifecycle.build_lifecycle_plan(*fixture(), now=NOW)
        for value in (None, "", "{}", '{"job_id":1,"job_id":2}', "NaN"):
            with self.subTest(value=value):
                settings = copy.deepcopy(plan["apply_job_settings"]["new_settings"])
                task = next(t for t in settings["tasks"] if t["task_key"] == "create_presentation_views")
                parameters = task["notebook_task"]["base_parameters"]
                if value is None:
                    parameters.pop("bounded_state_contract")
                else:
                    parameters["bounded_state_contract"] = value
                self.assertEqual(lifecycle.job_settings_fingerprint(settings), plan["contract"]["job_settings_sha256"])
                with self.assertRaises(ValueError):
                    lifecycle.verify_bound_lifecycle_job(lambda *args: {"job_id": int(lifecycle.BOUND_JOB_ID),
                                                                     "settings": settings}, plan["contract"])

    def test_missing_selection_wrong_flow_or_advanced_legacy_state_blocks_plan(self):
        for mutation in ("full_refresh", "selection", "flow", "state", "missing_native"):
            with self.subTest(mutation=mutation):
                args = list(fixture())
                native = args[1]
                if mutation == "full_refresh":
                    native["selected_update"]["full_refresh"] = True
                elif mutation == "selection":
                    native["selected_update"]["refresh_selection"] = []
                elif mutation == "flow":
                    native["selected_flow_names"].append("workspace.careflow360.silver_adt")
                elif mutation == "state":
                    next(iter(native["retained_legacy_state_after"].values()))["version"] = 6
                else:
                    native["status"] = "NOT_TESTED"
                native["sha256"] = lifecycle.canonical_digest({k: v for k, v in native.items() if k != "sha256"})
                with self.assertRaises(ValueError):
                    lifecycle.build_lifecycle_plan(*args, now=NOW)

    def test_native_protocol_timestamp_cannot_predate_parity_or_be_future_or_naive(self):
        for instant in (NOW - timedelta(minutes=2), NOW + timedelta(seconds=1), NOW.replace(tzinfo=None)):
            with self.subTest(instant=instant):
                args = list(fixture())
                native = args[1]
                native["verified_at"] = instant.isoformat()
                native["sha256"] = lifecycle.canonical_digest({k: v for k, v in native.items() if k != "sha256"})
                with self.assertRaisesRegex(ValueError, "timestamp"):
                    lifecycle.build_lifecycle_plan(*args, now=NOW)

    def test_catalog_case_fold_matches_alias_collision_and_rejects_ambiguous_inventory(self):
        alias = "workspace.careflow_probe_state_v2.bronze_vitals"
        for rows, message in (([alias.upper()], "already exists"),
                              (["workspace.unrelated.silver_adt"], "foreign"),
                              ([alias.replace("bronze", "silver"), alias.upper().replace("BRONZE", "SILVER")],
                               "duplicate")):
            with self.subTest(rows=rows):
                args = list(fixture())
                args[-1] = rows
                with self.assertRaisesRegex(ValueError, message):
                    lifecycle.build_lifecycle_plan(*args, now=NOW)

    def test_alias_collision_or_global_routing_override_blocks_plan(self):
        for collision in (True, False):
            with self.subTest(collision=collision):
                args = list(fixture())
                if collision:
                    args[-1] = ["workspace.careflow_probe_state_v2.bronze_vitals"]
                else:
                    args[2]["settings"]["parameters"] = [{"name": "pipeline_schema", "default": "careflow360"}]
                    args[0]["bound_job_settings_sha256"] = lifecycle.canonical_digest(args[2]["settings"])
                    args[0]["artifact_sha256"] = lifecycle.canonical_digest({k: v for k, v in args[0].items() if k != "artifact_sha256"})
                with self.assertRaises(ValueError):
                    lifecycle.build_lifecycle_plan(*args, now=NOW)

    def test_original_job_cannot_smuggle_reset_selections_extra_flows_or_parameters(self):
        for key, value in (("full_refresh_selection", ["silver_adt"]), ("reset_checkpoint_selection", ["silver_adt"]),
                           ("refresh_flow_selection", ["silver_adt"]), ("refresh_selection", ["silver_adt"]),
                           ("parameters", {"careflow.streaming_state_profile": "legacy"})):
            with self.subTest(key=key):
                args = list(fixture())
                target = next(t for t in args[2]["settings"]["tasks"] if t["task_key"] == "refresh_lakehouse")
                target["pipeline_task"][key] = value
                args[0]["bound_job_settings_sha256"] = lifecycle.canonical_digest(args[2]["settings"])
                args[0]["artifact_sha256"] = lifecycle.canonical_digest({k: v for k, v in args[0].items() if k != "artifact_sha256"})
                with self.assertRaisesRegex(ValueError, "expected legacy pipeline"):
                    lifecycle.build_lifecycle_plan(*args, now=NOW)

    def test_native_receipts_reject_resets_additional_flows_and_parameter_overrides(self):
        base = fixture()[1]["selected_update"]
        for key, value in (("full_refresh_selection", ["silver_adt"]), ("reset_checkpoint_selection", ["silver_adt"]),
                           ("refresh_flow_selection", ["silver_adt"]), ("parameters", {"unexpected": "override"}),
                           ("mode", "CONTINUOUS"), ("reset_checkpoint_selection", None)):
            with self.subTest(key=key, value=value):
                with self.assertRaises(ValueError):
                    lifecycle.validate_update_evidence({**base, key: value}, lifecycle.LEGACY_PIPELINE_ID,
                                                       base["update_id"], base["refresh_selection"])

    def test_selected_flow_receipt_rejects_unknown_missing_duplicate_or_unfinished_flows(self):
        names = [f"workspace.careflow360.bronze_{s}" for s in verifier.STREAMS]
        rows = [[name, "COMPLETED", "1"] for name in names]
        run = "99999999-1111-1111-1111-111111111111"
        self.assertEqual(lifecycle.selected_bronze_flows(lambda _: rows, "workspace", "careflow360", run), sorted(names))
        for bad in (rows[:-1], [*rows, rows[0]], [*rows, ["workspace.careflow360.silver_adt", "COMPLETED", "1"]],
                    [[names[0], "RUNNING", "1"], *rows[1:]], [[names[0], "COMPLETED", "2"], *rows[1:]]):
            with self.subTest(rows=bad):
                with self.assertRaises(ValueError):
                    lifecycle.selected_bronze_flows(lambda _: bad, "workspace", "careflow360", run)

    def test_lost_ack_is_recorded_and_never_resubmitted(self):
        calls, journal = [], []
        def cli(*command, payload=None):
            calls.append((command, payload))
            if command[1] == "get":
                return {"pipeline_id": command[2], "state": "IDLE", "spec": {"continuous": False, "serverless": True}}
            raise TimeoutError("generated lost response")
        with self.assertRaisesRegex(RuntimeError, "uncertain"):
            lifecycle.start_incremental(cli, lifecycle.LEGACY_PIPELINE_ID, ["workspace.careflow360.bronze_adt"],
                                        lambda stage, value: journal.append(stage))
        self.assertEqual([c[0][1] for c in calls], ["get", "start-update"])
        self.assertEqual(journal, ["SUBMISSION_INTENT", "SUBMISSION_UNCERTAIN"])

    def test_poll_failure_or_reset_does_not_start_a_replacement_update(self):
        for state in ("FAILED", "RESETTING", "unknown"):
            with self.subTest(state=state):
                commands = []
                def cli(*command, payload=None):
                    commands.append(command)
                    if command[1] == "get":
                        return {"pipeline_id": command[2], "state": "IDLE", "spec": {"continuous": False, "serverless": True}}
                    if command[1] == "start-update":
                        return {"update_id": "99999999-1111-1111-1111-111111111111"}
                    return {"update": {"pipeline_id": command[2], "update_id": command[3], "state": state,
                                       "full_refresh": False, "refresh_selection": []}}
                with self.assertRaises(RuntimeError):
                    lifecycle.start_incremental(cli, lifecycle.LEGACY_PIPELINE_ID, [], lambda *a: None)
                self.assertEqual(sum(c[1] == "start-update" for c in commands), 1)

    def test_unsafe_refresh_selection_never_reaches_pipeline_or_transport(self):
        client = SimpleNamespace(config=SimpleNamespace(host="https://synthetic.databricks.com"))
        for selection in (["workspace.careflow360.silver_vitals"], [[1]],
                          ["workspace.careflow360.bronze_adt", "Workspace.careflow360.bronze_adt"]):
            with self.subTest(selection=selection):
                with self.assertRaisesRegex(ValueError, "incremental selection"):
                    lifecycle.start_incremental(lambda *a: self.fail("request"), lifecycle.LEGACY_PIPELINE_ID,
                                                selection, lambda *a: self.fail("journal"))
                with self.assertRaisesRegex(ValueError, "incremental selection"):
                    lifecycle.single_update_post(client, lifecycle.LEGACY_PIPELINE_ID,
                                                 {"full_refresh": False, "refresh_selection": selection},
                                                 post=lambda *a, **k: self.fail("submission"))

    def test_pipeline_poll_never_starts_at_expired_deadline(self):
        calls, stages = [], []
        now = [0]
        def cli(group, action, identity, *extra, payload=None):
            calls.append(action)
            if action == "get":
                return {"pipeline_id": identity, "state": "IDLE", "spec": {"continuous": False, "serverless": True}}
            if action == "start-update":
                return {"update_id": "99999999-1111-1111-1111-111111111111"}
            return {"update": {"pipeline_id": identity, "update_id": extra[0],
                               "state": "RUNNING", "full_refresh": False}}
        def pause(seconds):
            now[0] += seconds
        with self.assertRaisesRegex(TimeoutError, "unresolved"):
            lifecycle.start_incremental(cli, lifecycle.LEGACY_PIPELINE_ID, [],
                                       lambda stage, data: stages.append(stage),
                                       timeout=1, clock=lambda: now[0], pause=pause)
        self.assertEqual(calls, ["get", "start-update", "get-update"])
        self.assertEqual(stages[-1], "TIMEOUT")

    def test_single_post_rejects_ambiguous_authority_before_authentication(self):
        for host in ("https://synthetic.databricks.com:443", "https://synthetic.databricks.com?",
                     "https://synthetic.databricks.com#"):
            with self.subTest(host=host), self.assertRaisesRegex(ValueError, "destination"):
                client = SimpleNamespace(config=SimpleNamespace(host=host))
                lifecycle.single_update_post(client, lifecycle.LEGACY_PIPELINE_ID,
                                             {"full_refresh": False, "refresh_selection": []},
                                             post=lambda *a, **k: self.fail("submission"))

    def test_candidate_readback_must_confirm_returned_producer_name(self):
        plan = lifecycle.build_lifecycle_plan(*fixture(), now=NOW)
        name = next(iter(plan["contract"]["candidate_outputs"]))
        table = output_metadata(name)
        table["full_name"] += "_elsewhere"
        with self.assertRaisesRegex(ValueError, "requested name"):
            lifecycle.verify_candidate_objects(lambda *a: table, lambda _: self.fail("SQL"),
                                               plan["contract"])

    def test_retained_stream_objects_must_have_distinct_physical_ids(self):
        def cli(group, action, name):
            return {**output_metadata(name), "table_type": "STREAMING_TABLE",
                    "pipeline_id": lifecycle.LEGACY_PIPELINE_ID, "data_source_format": "DELTA",
                    "table_id": "99999999-1111-1111-1111-111111111111"}
        with self.assertRaisesRegex(ValueError, "identities are aliased"):
            lifecycle.retained_state_snapshot(cli, lambda _: [["5"]], "workspace", "careflow360")

    def test_transport_does_not_follow_redirects_or_retry_uncertain_post(self):
        client = SimpleNamespace(config=SimpleNamespace(host="https://synthetic.databricks.com", authenticate=lambda: {}))
        calls = []
        def post(*args, **kwargs):
            calls.append((args, kwargs))
            return SimpleNamespace(status_code=307)
        with self.assertRaises(RuntimeError):
            lifecycle.single_update_post(client, lifecycle.LEGACY_PIPELINE_ID,
                                         {"full_refresh": False, "refresh_selection": []}, post=post)
        self.assertEqual(len(calls), 1)
        self.assertFalse(calls[0][1]["allow_redirects"])
        self.assertEqual(calls[0][1]["timeout"], (10, 45))

    def test_export_must_match_actual_library_bytes(self):
        path = "src/pipelines/02_silver.py"
        deployed = "/Workspace/Users/operator/candidate/" + path
        spec = {"libraries": [{"file": {"path": deployed}}]}
        bindings = lifecycle.source_bindings(lambda *args: None, spec, [path])
        source = (ROOT / path).read_bytes()
        self.assertEqual(lifecycle.verify_deployed_sources(lambda *a: {"content": base64.b64encode(source).decode()}, bindings), bindings)
        with self.assertRaisesRegex(ValueError, "differs"):
            lifecycle.verify_deployed_sources(lambda *a: {"content": base64.b64encode(source + b"\n# drift").decode()}, bindings)
        with self.assertRaises(ValueError):
            lifecycle.source_bindings(lambda *a: None, {"libraries": spec["libraries"] * 2}, [path])

    def test_library_paths_must_be_canonical_and_glob_listing_complete(self):
        local = "src/pipelines/02_silver.py"
        base = "/Workspace/Users/operator/candidate/"
        for path in (base + "../candidate/" + local, base + "/" + local, base + "private\n/" + local):
            with self.subTest(path=path), self.assertRaises(ValueError):
                lifecycle.source_bindings(lambda *a: None, {"libraries": [{"file": {"path": path}}]}, [local])
        spec = {"libraries": [{"glob": {"include": base + "src/pipelines/**"}}]}
        response = {"has_more": True, "objects": [{"path": base + local, "object_type": "FILE"}]}
        with self.assertRaises(ValueError):
            lifecycle.source_bindings(lambda *a: response, spec, [local])

    def test_library_glob_must_return_members_of_its_own_folder(self):
        local = "src/pipelines/02_silver.py"
        base = "/Workspace/Users/operator/candidate/"
        spec = {"libraries": [{"glob": {"include": base + "src/pipelines/**"}}]}
        response = {"objects": [{"path": "/Workspace/Users/operator/foreign/" + local, "object_type": "FILE"}]}
        with self.assertRaises(ValueError):
            lifecycle.source_bindings(lambda *a: response, spec, [local])

    def test_export_path_is_rechecked_before_workspace_call(self):
        local = "src/pipelines/02_silver.py"
        data = (ROOT / local).read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        binding = {"local_path": local, "workspace_path": "/Workspace/Users/../user/project/" + local,
                   "format": "RAW", "sha256": digest}
        cli = Mock(return_value={"content":base64.b64encode(data).decode()})
        with self.assertRaises(ValueError):
            lifecycle.verify_deployed_sources(cli, [binding])
        cli.assert_not_called()

    def test_selected_flow_ignores_only_known_status_free_executor_telemetry(self):
        import sqlite3
        class Maximum:
            def __init__(self):
                self.values = []

            def step(self, value):
                if value is not None:
                    self.values.append(value)

            def finalize(self):
                return max(self.values, default=None)

        run = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
        flows = sorted(f"workspace.careflow360.bronze_{s}" for s in lifecycle.STREAMS)
        metrics = '{"flow_progress":{"metrics":{"executor_time_ms":140,"executor_cpu_time_ms":96}}}'
        complete = '{"flow_progress":{"status":"COMPLETED"}}'
        with sqlite3.connect(":memory:") as db:
            db.create_function("regexp", 2, lambda pattern, value: bool(value and re.search(pattern, value)))
            db.create_aggregate("max", 1, Maximum)
            db.execute("CREATE TABLE events(flow_name,update_id,event_type,details,level,timestamp)")
            for flow in flows:
                db.execute("INSERT INTO events VALUES (?, ?, 'flow_progress', ?, 'INFO', 1)", (flow, run, complete))
                db.execute("INSERT INTO events VALUES (?, ?, 'flow_progress', ?, 'METRICS', 2)", (flow, run, metrics))
            def query(statement):
                sql = statement.replace("event_log(TABLE(workspace.careflow360.bronze_adt))", "events AS origin")
                return db.execute(sql.replace("get_json_object", "json_extract").replace(" RLIKE ", " REGEXP ")).fetchall()
            self.assertEqual(lifecycle.selected_bronze_flows(query, "workspace", "careflow360", run), flows)
            db.execute("UPDATE events SET details=? WHERE timestamp=2", ('{"flow_progress":{"status":"FAILED"}}',))
            with self.assertRaises(ValueError):
                lifecycle.selected_bronze_flows(query, "workspace", "careflow360", run)

    def test_incremental_update_rejects_nonboolean_safety_flags(self):
        identifier = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
        base = {"pipeline_id": lifecycle.LEGACY_PIPELINE_ID, "update_id": identifier, "full_refresh": False}
        for flags in ({"test_only": None}, {"validate_only":0}, {"test_only":""}):
            with self.subTest(flags=flags), self.assertRaises(ValueError):
                lifecycle.validate_update_evidence({**base, **flags}, lifecycle.LEGACY_PIPELINE_ID, identifier, [])

    def test_default_native_runner_makes_no_workspace_call(self):
        with patch.object(sys, "argv", ["acceptance"]), patch.object(acceptance, "command_adapter") as adapter:
            acceptance.main()
        adapter.assert_not_called()

    def test_protocol_completes_two_bound_comparisons_and_stops_on_first_failure(self):
        for invalid in (None, "status", "routing", "pipeline_spec"):
            with self.subTest(invalid=invalid):
                plan, native, job, _, _ = fixture()
                first, second = plan["verifications"]
                now = datetime.now(timezone.utc)
                first["verified_at"] = (now - timedelta(minutes=2)).isoformat()
                second["verified_at"] = (now - timedelta(minutes=1)).isoformat()
                if invalid == "status":
                    first["verification_status"] = "FAIL"
                elif invalid == "routing":
                    first["live_silver_schema"] = "different_silver"
                    old = "workspace.careflow360_silver.patient_location_history"
                    first["output_snapshots"]["workspace.different_silver.patient_location_history"] = (
                        first["output_snapshots"].pop(old)
                    )
                elif invalid == "pipeline_spec":
                    first["pipeline_spec_sha256"] = {**first["pipeline_spec_sha256"], "candidate": "9" * 64}
                reference = {"catalog": "workspace", "live_schema": "careflow360", "live_silver_schema": "careflow360_silver",
                             "gold_schema": "careflow360_gold", "candidate_schema": first["candidate_schema"],
                             "candidate_pipeline_id": first["candidate_pipeline_id"]}
                source = {key: {"name": f"workspace.careflow360.bronze_{key}", "table_id": value,
                                "version": first["source_versions"][key]} for key, value in first["source_table_ids"].items()}
                submitted, stages = [], []
                updates = [native["selected_update"], {"update_id": first["candidate_update_id"]},
                           {"update_id": second["candidate_update_id"]}]
                def start(cli, pipeline, selection, record):
                    submitted.append((pipeline, selection))
                    return updates[len(submitted) - 1]
                with patch.object(acceptance, "preflight", return_value={
                         "deployed_sources": native["deployed_sources"],
                         "pipeline_spec_sha256": second["pipeline_spec_sha256"],
                         "reviewed_source_sha256": second["reviewed_source_sha256"],
                     }), \
                     patch.object(acceptance, "source_snapshot", return_value=source), \
                     patch.object(acceptance, "retained_state_snapshot", return_value=native["retained_legacy_state_after"]), \
                     patch.object(acceptance, "selected_bronze_flows", return_value=native["selected_flow_names"]), \
                     patch.object(acceptance, "start_incremental", side_effect=start):
                    call = lambda: acceptance.run_protocol(None, None, reference,
                        lambda index, previous: (first, second)[index - 1], lambda stage, value: stages.append(stage))
                    if invalid:
                        with self.assertRaises(ValueError):
                            call()
                        self.assertEqual(len(submitted), 2)
                        self.assertNotIn("VERIFIED_1", stages)
                    else:
                        result = call()
                        self.assertEqual(len(submitted), 3)
                        self.assertEqual(result["verification_digests"], [lifecycle.canonical_digest(v) for v in (first, second)])
                        self.assertEqual(stages[-2:], ["VERIFIED_1", "VERIFIED_2"])
                self.assertEqual(submitted[0], (lifecycle.LEGACY_PIPELINE_ID, [source[s]["name"] for s in verifier.STREAMS]))
                self.assertEqual(submitted[1], (first["candidate_pipeline_id"], []))

    def test_protocol_source_drift_after_bronze_probe_stops_before_candidate(self):
        first = fixture()[0]["verifications"][0]
        reference = {"catalog": first["catalog"], "live_schema": first["live_schema"]}
        source = {s: {"name": f"workspace.careflow360.bronze_{s}", "table_id": value, "version": 5}
                  for s, value in first["source_table_ids"].items()}
        changed = copy.deepcopy(source)
        changed["vitals"]["version"] = 6
        with patch.object(acceptance, "preflight", return_value={}), \
             patch.object(acceptance, "source_snapshot", side_effect=[source, changed]), \
             patch.object(acceptance, "retained_state_snapshot", return_value={}), \
             patch.object(acceptance, "selected_bronze_flows", return_value=[]), \
             patch.object(acceptance, "start_incremental", return_value={"update_id": first["legacy_update_id"]}) as start:
            with self.assertRaisesRegex(ValueError, "changed frozen input"):
                acceptance.run_protocol(None, None, reference, lambda *args: self.fail("verification ran"), lambda *args: None)
        self.assertEqual(start.call_count, 1)

    def test_default_presentation_route_remains_legacy_and_opt_in_skips_only_controlled_views(self):
        tree = ast.parse((ROOT / "src/notebooks/03_create_views.py").read_text())
        loops = [n for n in tree.body if isinstance(n, ast.For) and isinstance(n.iter, ast.Name)
                 and n.iter.id in {"bronze_tables", "silver_tables", "gold_tables"}]
        for enabled in (False, True):
            calls = []
            class SQL:
                catalog = SimpleNamespace(tableExists=lambda _: True)
                def sql(self, statement):
                    calls.append(statement)
            scope = {"spark": SQL(), "BOUNDED_STATE_CONTRACT": "binding" if enabled else "",
                     "CATALOG": "workspace", "PIPELINE_SCHEMA": "careflow360", "BRONZE_SCHEMA": "careflow360_bronze",
                     "SILVER_SCHEMA": "careflow360_silver", "GOLD_SCHEMA": "careflow360_gold",
                     "bronze_tables": ["bronze_vitals"], "silver_tables": ["silver_triage"], "gold_tables": ["gold_patient_360"],
                     "projection": lambda _: "event_id"}
            exec(compile(ast.Module(body=loops, type_ignores=[]), "routes", "exec"), scope)
            self.assertEqual(len(calls), 1 if enabled else 3)
            self.assertTrue(all("workspace.careflow360." in sql for sql in calls))


if __name__ == "__main__":
    unittest.main()
