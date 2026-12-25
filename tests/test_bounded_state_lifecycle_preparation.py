"""Actual read-only preparer entry points with generated CLI/SQL responses."""
import base64
import ast
import copy
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from urllib.parse import parse_qs, urlsplit

from test_bounded_state_cutover_evidence import output_metadata
from test_bounded_state_lifecycle import fixture

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import bounded_state_lifecycle as lifecycle
import prepare_bounded_state_lifecycle as preparer
import run_bounded_state_acceptance as acceptance


def preparation_context():
    """Consistent generated readbacks, using real validators and current bytes."""
    plan, native, job, _, _ = fixture()
    now = datetime.now(timezone.utc)
    for index, receipt in enumerate(plan["verifications"]):
        receipt["verified_at"] = (now - timedelta(minutes=5 - index)).isoformat()
    plan["prepared_at"] = (now - timedelta(minutes=2)).isoformat()
    native["verified_at"] = (now - timedelta(minutes=3)).isoformat()
    bindings = native["deployed_sources"]
    presentation = next(t for t in job["settings"]["tasks"] if t["task_key"] == "create_presentation_views")
    next(v for v in bindings if v["role"] == "presentation")["workspace_path"] = presentation["notebook_task"]["notebook_path"]
    specs = {}
    for role, schema in (("legacy", "careflow360"), ("candidate", "careflow_probe_state_v2")):
        config = {"careflow.catalog": "workspace", "careflow.schema": schema}
        if role == "candidate":
            config.update({"careflow.streaming_state_profile": "isolated_v2", "careflow.bronze_source_schema": "careflow360"})
        specs[role] = {"catalog": "workspace", "schema": schema, "continuous": False, "serverless": True,
                       "configuration": config,
                       "libraries": [{"file": {"path": value["workspace_path"]}} for value in bindings if value["role"] == role]}
    for receipt in plan["verifications"]:
        receipt["pipeline_spec_sha256"] = {role: lifecycle.canonical_digest(spec) for role, spec in specs.items()}
    second = plan["verifications"][1]
    history = next(v for v in plan["changes"] if v["view"].endswith(".patient_location_history"))
    history["columns"] = output_metadata(history["view"])["columns"]
    plan["artifact_sha256"] = lifecycle.canonical_digest({k: v for k, v in plan.items() if k != "artifact_sha256"})
    native["verification_digests"] = [lifecycle.canonical_digest(v) for v in plan["verifications"]]
    native["sha256"] = lifecycle.canonical_digest({k: v for k, v in native.items() if k != "sha256"})
    views = {v["view"]: {"full_name": v["view"], "table_type": "VIEW", "table_id": v["table_id"],
                          "owner": v["owner"], "columns": copy.deepcopy(v["columns"]),
                          "view_definition": v["before_definition"]} for v in plan["changes"]}
    grants = {v["view"]: {"privilege_assignments": copy.deepcopy(v["grants"])} for v in plan["changes"]}
    calls = []

    def cli(*args, **kwargs):
        calls.append(list(args))
        if args[:2] == ("jobs", "get"):
            return copy.deepcopy(job)
        if args[:2] == ("grants", "get"):
            return copy.deepcopy(grants[args[3]])
        if args[:2] == ("tables", "get"):
            name = args[2]
            if name in views:
                return copy.deepcopy(views[name])
            if name.startswith("workspace.careflow360.bronze_"):
                stream = name.rsplit("bronze_", 1)[1]
                return {"full_name": name, "table_id": second["source_table_ids"][stream], "data_source_format": "DELTA",
                        "columns": [{"name": "event_id", "type_text": "string"}]}
            return output_metadata(name)
        if args[0] == "pipelines":
            role = "legacy" if args[2] == lifecycle.LEGACY_PIPELINE_ID else "candidate"
            if args[1] == "get":
                return {"pipeline_id": args[2], "state": "IDLE", "spec": copy.deepcopy(specs[role])}
            if args[1] == "list-updates":
                return {"updates": [{"state": "COMPLETED", "full_refresh": False, "update_id": second[role + "_update_id"], "pipeline_id": args[2]}]}
            if args[1] == "get-update":
                return {"update": copy.deepcopy(native["selected_update"])}
        if args[:2] == ("api", "get"):
            path = args[2]
            if "/jobs/runs/list?" in path:
                return {"runs": []}
            if "/unity-catalog/tables?" in path:
                return {"tables": [{"full_name": name} for name in second["output_snapshots"] if ".careflow_probe_state_v2." in name]}
            if "/workspace/export?" in path:
                exported = parse_qs(urlsplit(path).query)["path"][0]
                local = next(v["local_path"] for v in bindings if v["workspace_path"] == exported)
                return {"content": base64.b64encode((ROOT / local).read_bytes()).decode()}
        raise AssertionError(("Unexpected generated CLI request", args, kwargs))

    def query(sql):
        if sql.strip().startswith("DESCRIBE HISTORY"):
            return [[5]]
        if "event_log(TABLE(" in sql:
            return [[value, "COMPLETED", 1] for value in native["selected_flow_names"]]
        raise AssertionError(("Unexpected generated SQL", sql))

    reference = {"catalog": "workspace", "live_schema": "careflow360", "live_silver_schema": "careflow360_silver",
                 "gold_schema": "careflow360_gold", "candidate_schema": "careflow_probe_state_v2",
                 "candidate_pipeline_id": second["candidate_pipeline_id"]}
    return plan, native, job, specs, views, grants, calls, cli, query, reference


class LifecyclePreparationTests(unittest.TestCase):
    def test_all_twelve_consumers_are_read_twice_and_exact_inverse_is_preserved(self):
        plan, native, _, _, views, _, calls, cli, query, _ = preparation_context()
        result = preparer.prepare(cli, query, plan, native)
        for name in views:
            with self.subTest(view=name):
                self.assertGreaterEqual(calls.count(["tables", "get", name]), 2)
                self.assertEqual(calls.count(["grants", "get", "table", name]), 2)
        self.assertEqual(result["inverse_views"], [c["rollback_sql"] for c in reversed(plan["changes"])])

    def test_candidate_inventory_with_unresolved_page_is_rejected(self):
        plan, native, _, _, _, _, _, cli, query, _ = preparation_context()
        def incomplete(*args, **kwargs):
            response = cli(*args, **kwargs)
            if args[:2] == ("api", "get") and "/unity-catalog/tables?" in args[2]:
                response["has_more"] = True
            return response
        with self.assertRaisesRegex(ValueError, "Incomplete candidate alias"):
            preparer.prepare(incomplete, query, plan, native)

    def test_every_consumer_is_revalidated_after_the_first_read(self):
        for target in (change["view"] for change in fixture()[0]["changes"]):
            with self.subTest(view=target):
                plan, native, _, _, views, _, _, cli, query, _ = preparation_context()
                def drift(*args, **kwargs):
                    result = cli(*args, **kwargs)
                    if args == ("grants", "get", "table", target):
                        views[target]["owner"] = "changed-generated-owner"
                    return result
                with self.assertRaisesRegex(ValueError, "Consumer|consumer"):
                    preparer.prepare(drift, query, plan, native)

    def test_stale_consumer_identity_acl_columns_and_exact_definition_fail_closed(self):
        target = "workspace.careflow360_gold.patient_360"
        for phase in ("before", "after_first_read"):
            for mutation in ("absent", "type", "identity", "owner", "grants", "columns", "column_metadata",
                             "definition", "equivalent_whitespace", "metadata_api_failure", "grants_api_failure"):
                with self.subTest(phase=phase, mutation=mutation):
                    plan, native, _, _, views, grants, _, cli, query, _ = preparation_context()
                    def mutate():
                        if mutation == "absent":
                            views[target] = {}
                        elif mutation == "type":
                            views[target]["table_type"] = "MATERIALIZED_VIEW"
                        elif mutation == "identity":
                            views[target]["table_id"] = "ffffffff-ffff-ffff-ffff-ffffffffffff"
                        elif mutation == "owner":
                            views[target]["owner"] = "changed-generated-owner"
                        elif mutation == "grants":
                            grants[target] = {"privilege_assignments": [{"principal": "generated-group", "privileges": ["SELECT"]}]}
                        elif mutation == "columns":
                            views[target]["columns"][0]["type_text"] = "bigint"
                        elif mutation == "column_metadata":
                            views[target]["columns"][0]["comment"] = "changed generated comment"
                        elif mutation == "definition":
                            views[target]["view_definition"] = "SELECT event_id FROM workspace.careflow360.gold_live_alerts"
                        elif mutation == "equivalent_whitespace":
                            views[target]["view_definition"] += "\n"
                    ready = phase == "before"
                    if ready:
                        mutate()
                    def changed(*args, **kwargs):
                        nonlocal ready
                        if ready and ((mutation == "metadata_api_failure" and args == ("tables", "get", target))
                                      or (mutation == "grants_api_failure" and args == ("grants", "get", "table", target))):
                            raise RuntimeError("Generated API read failure")
                        result = cli(*args, **kwargs)
                        if not ready and args == ("grants", "get", "table", target):
                            mutate()
                            ready = True
                        return result
                    with self.assertRaises((ValueError, RuntimeError)):
                        preparer.prepare(changed, query, plan, native)

    def test_invalid_cutover_artifact_is_rejected_before_api_reads(self):
        plan, native, _, _, _, _, calls, cli, query, _ = preparation_context()
        plan["artifact_sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "checksum"):
            preparer.prepare(cli, query, plan, native)
        self.assertEqual(calls, [])

    def test_privilege_order_is_normalized_without_changing_the_exact_inverse(self):
        plan, native, _, _, _, grants, _, cli, query, _ = preparation_context()
        change = next(c for c in plan["changes"] if c["view"].endswith(".patient_360"))
        change["grants"] = [{"principal": "generated-a", "privileges": ["SELECT"]},
                            {"principal": "generated-b", "privileges": ["SELECT"]}]
        grants[change["view"]] = {"privilege_assignments": list(reversed(copy.deepcopy(change["grants"])))}
        plan["artifact_sha256"] = lifecycle.canonical_digest({k: v for k, v in plan.items() if k != "artifact_sha256"})
        result = preparer.prepare(cli, query, plan, native)
        self.assertIn(change["rollback_sql"], result["inverse_views"])


class EffectivePipelineRoutingTests(unittest.TestCase):
    def test_protocol_rejects_effective_route_drift_before_any_submission(self):
        changes = [(role, key, value) for role in ("legacy", "candidate")
                   for key, value in (("careflow.catalog", "unrelated_catalog"),
                                      ("careflow.schema", "different_state_v2"))]
        changes += [("legacy", "careflow.landing_volume", "unrelated_volume"),
                    ("candidate", "careflow.schema", None), ("candidate", "configuration", None),
                    ("generator", "catalog", "unrelated_catalog"), ("generator", "schema", "unrelated_schema"),
                    ("generator", "volume", "unrelated_volume"), ("override", "volume", "unrelated_volume"),
                    ("override", "schema", "unrelated_schema")]
        for role, key, value in changes:
            with self.subTest(role=role, key=key):
                _, _, job, specs, _, _, _, cli, query, reference = preparation_context()
                if role == "generator":
                    task = next(t for t in job["settings"]["tasks"] if t["task_key"] == "generate_sample_events")
                    task["notebook_task"]["base_parameters"][key] = value
                elif role == "override":
                    job["settings"]["parameters"] = [{"name": key, "default": value}]
                elif key == "configuration":
                    specs[role][key] = value
                elif value is None:
                    specs[role]["configuration"].pop(key)
                else:
                    specs[role]["configuration"][key] = value
                submissions = []
                def stop_at_submission(*args, **kwargs):
                    if args[:2] == ("pipelines", "start-update"):
                        submissions.append((args, kwargs))
                        raise RuntimeError("Generated stop; no native request")
                    return cli(*args, **kwargs)
                with self.assertRaises(ValueError):
                    acceptance.run_protocol(stop_at_submission, query, reference,
                                            lambda *args: self.fail("Verification should not run"), lambda *args: None)
                self.assertEqual(submissions, [])

    def test_effective_defaults_match_pipeline_code_and_explicit_candidate_schema_is_required(self):
        _, _, _, specs, _, _, _, cli, _, reference = preparation_context()
        specs["legacy"]["configuration"] = {}
        specs["candidate"]["configuration"].pop("careflow.catalog")
        acceptance.preflight(cli, reference)
        for role, path in (("legacy", "src/pipelines/01_bronze.py"), ("candidate", "src/pipelines/02_silver.py")):
            config = specs[role]["configuration"]
            tree = ast.parse((ROOT / path).read_text())
            names = {"CATALOG", "SCHEMA", "VOLUME", "ROOT", "STATE_PROFILE", "BRONZE_SOURCE_SCHEMA"}
            assignments = [node for node in tree.body if isinstance(node, ast.Assign)
                           and any(isinstance(target, ast.Name) and target.id in names for target in node.targets)]
            scope = {"spark": SimpleNamespace(conf=SimpleNamespace(get=lambda key, default: config.get(key, default)))}
            exec(compile(ast.Module(body=assignments, type_ignores=[]), str(ROOT / path), "exec"), scope)
            self.assertEqual(scope["CATALOG"], reference["catalog"])
            self.assertEqual(scope["SCHEMA"], reference["live_schema"] if role == "legacy" else reference["candidate_schema"])
            if role == "legacy":
                self.assertEqual(scope["ROOT"], "/Volumes/workspace/careflow360/landing/events")

    def test_explicit_landing_volume_is_allowed_when_both_bound_routes_match(self):
        _, _, job, specs, _, _, _, cli, _, reference = preparation_context()
        generator = next(t for t in job["settings"]["tasks"] if t["task_key"] == "generate_sample_events")
        generator["notebook_task"]["base_parameters"]["volume"] = "retained_landing"
        specs["legacy"]["configuration"]["careflow.landing_volume"] = "retained_landing"
        job["settings"]["parameters"] = [{"name": "volume", "default": "retained_landing"}]
        acceptance.preflight(cli, reference)

    def test_preparation_rejects_wrong_effective_route_even_with_matching_spec_hashes(self):
        for role, key, value in (("legacy", "careflow.catalog", "unrelated_catalog"),
                                 ("candidate", "careflow.schema", "different_state_v2"),
                                 ("legacy", "careflow.landing_volume", "unrelated_volume")):
            with self.subTest(role=role, key=key):
                plan, native, _, specs, _, _, _, cli, query, _ = preparation_context()
                specs[role]["configuration"][key] = value
                for receipt in plan["verifications"]:
                    receipt["pipeline_spec_sha256"][role] = lifecycle.canonical_digest(specs[role])
                plan["artifact_sha256"] = lifecycle.canonical_digest({k: v for k, v in plan.items() if k != "artifact_sha256"})
                native["verification_digests"] = [lifecycle.canonical_digest(v) for v in plan["verifications"]]
                native["sha256"] = lifecycle.canonical_digest({k: v for k, v in native.items() if k != "sha256"})
                with self.assertRaises(ValueError):
                    preparer.prepare(cli, query, plan, native)


if __name__ == "__main__":
    unittest.main()
