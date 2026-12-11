"""Exercise migration evidence and reversible consumer planning without writes."""
import copy
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import verify_bounded_state_candidate as verification
import prepare_bounded_state_cutover as cutover


NOW = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)


def receipt():
    return {
        "format_version": 1, "verified_at": (NOW - timedelta(minutes=2)).isoformat(),
        "catalog": "workspace", "live_schema": "careflow360",
        "live_silver_schema": "careflow360_silver", "candidate_schema": "careflow_probe_state_v2",
        "candidate_pipeline_id": "11111111-1111-1111-1111-111111111111",
        "candidate_update_id": "22222222-2222-2222-2222-222222222222",
        "source_versions": {stream: 5 for stream in verification.STREAMS},
        "event_ids": {stream: {"repeated": 0, "conflicting": 0} for stream in verification.STREAMS},
        "outputs": {name: {"live": 20, "candidate": 20, "live_only": 0, "candidate_only": 0}
                    for name in (*verification.OUTPUTS, "normalized_cdc")},
    }


class CutoverEvidenceTests(unittest.TestCase):
    def test_only_the_actual_paused_bound_job_can_establish_a_freeze(self):
        candidate = "11111111-1111-1111-1111-111111111111"
        job = {"job_id": 484367296292508, "settings": {"schedule": {"pause_status": "PAUSED"},
                "tasks": [{"task_key": "refresh_lakehouse", "pipeline_task": {
                    "pipeline_id": cutover.LEGACY_PIPELINE_ID}}]}}
        cutover.validate_bound_job(job, cutover.BOUND_JOB_ID, candidate)
        invalid = []
        invalid.append(({**job, "job_id": 123}, cutover.BOUND_JOB_ID, candidate))
        invalid.append(({**job, "job_id": True}, cutover.BOUND_JOB_ID, candidate))
        invalid.append((job, "123", candidate))
        invalid.append((job, cutover.BOUND_JOB_ID, cutover.LEGACY_PIPELINE_ID))
        wrong_pipeline = copy.deepcopy(job)
        wrong_pipeline["settings"]["tasks"][0]["pipeline_task"]["pipeline_id"] = candidate
        invalid.append((wrong_pipeline, cutover.BOUND_JOB_ID, candidate))
        active_schedule = copy.deepcopy(job)
        active_schedule["settings"]["schedule"]["pause_status"] = "UNPAUSED"
        invalid.append((active_schedule, cutover.BOUND_JOB_ID, candidate))
        for arguments in invalid:
            with self.subTest(arguments=arguments), self.assertRaises(ValueError):
                cutover.validate_bound_job(*arguments)

    def test_two_distinct_updates_match_same_complete_evidence(self):
        first = receipt()
        second = copy.deepcopy(first)
        second["verified_at"] = (NOW - timedelta(minutes=1)).isoformat()
        second["candidate_update_id"] = "33333333-3333-3333-3333-333333333333"
        verification.validate_repeat(first, second, now=NOW)
        for field, value in (
            ("candidate_update_id", first["candidate_update_id"]),
            ("candidate_pipeline_id", "44444444-4444-4444-4444-444444444444"),
            ("source_versions", {stream: 6 for stream in verification.STREAMS}),
            ("verified_at", first["verified_at"]),
        ):
            with self.subTest(field=field), self.assertRaises(ValueError):
                verification.validate_repeat(first, {**second, field: value}, now=NOW)

    def test_incomplete_stale_conflicting_and_empty_evidence_cannot_pass(self):
        variants = []
        for field, value in (
            ("format_version", True), ("verified_at", "2026-12-10T12:00:00"),
            ("verified_at", (NOW - timedelta(hours=2)).isoformat()),
            ("verified_at", (NOW + timedelta(seconds=1)).isoformat()),
            ("source_versions", {}), ("event_ids", {}), ("outputs", {}),
        ):
            variants.append({**receipt(), field: value})
        conflict = receipt()
        conflict["event_ids"]["adt"]["conflicting"] = 1
        variants.append(conflict)
        mismatch = receipt()
        mismatch["outputs"]["silver_vitals"]["candidate_only"] = 1
        variants.append(mismatch)
        missing = receipt()
        del missing["outputs"]["silver_event_rejections"]
        variants.append(missing)
        empty = receipt()
        empty["outputs"]["silver_triage"].update(live=0, candidate=0)
        variants.append(empty)
        for variant in variants:
            with self.subTest(variant=variant), self.assertRaises(ValueError):
                verification.validate_receipt(variant, now=NOW)

    def test_consumer_plan_preserves_definition_identity_and_permissions(self):
        table = {"full_name": "workspace.careflow360_gold.patient_360", "table_type": "VIEW",
                 "table_id": "view-id", "owner": "synthetic-owner",
                 "view_definition": "SELECT patient_id FROM workspace.careflow360.gold_patient_360",
                 "columns": [{"name": "patient_id", "type_text": "string"}]}
        grants = {"privilege_assignments": [{"principal": "synthetic-readers", "privileges": ["SELECT"]}]}
        change = cutover.consumer_change(table, grants, table["full_name"],
                                         "workspace.careflow_probe_state_v2.gold_patient_360",
                                         "workspace.careflow360.gold_patient_360")
        self.assertEqual(change["table_id"], "view-id")
        self.assertEqual(change["owner"], "synthetic-owner")
        self.assertEqual(change["grants"], grants["privilege_assignments"])
        self.assertEqual(change["apply_sql"], "ALTER VIEW workspace.careflow360_gold.patient_360 "
                         "AS SELECT `patient_id` FROM workspace.careflow_probe_state_v2.gold_patient_360")
        self.assertEqual(change["rollback_sql"], "ALTER VIEW " + table["full_name"] + " AS "
                         + table["view_definition"])
        for field, value in (("table_type", "MANAGED"), ("table_id", ""), ("owner", ""),
                             ("view_definition", None), ("columns", [])):
            with self.subTest(field=field), self.assertRaises(ValueError):
                cutover.consumer_change({**table, field: value}, grants, table["full_name"],
                                         "workspace.careflow_probe_state_v2.gold_patient_360",
                                         "workspace.careflow360.gold_patient_360")
        with self.assertRaises(ValueError):
            cutover.consumer_change(table, {"unexpected": []}, table["full_name"],
                                     "workspace.careflow_probe_state_v2.gold_patient_360",
                                     "workspace.careflow360.gold_patient_360")
        for definition in (table["view_definition"] + " WHERE patient_id IS NOT NULL",
                           "SELECT patient_id FROM workspace.another_source.gold_patient_360"):
            with self.assertRaises(ValueError):
                cutover.consumer_change({**table, "view_definition": definition}, grants,
                                         table["full_name"], "workspace.careflow_probe_state_v2.gold_patient_360",
                                         "workspace.careflow360.gold_patient_360")

    def test_history_plan_reuses_the_canonical_endpoint_definition(self):
        old_source = "workspace.careflow360.silver_adt"
        new_source = "workspace.careflow_probe_state_v2.silver_adt"
        table = {"full_name": "workspace.careflow360_silver.patient_location_history", "table_type": "VIEW",
                 "table_id": "location-view-id", "owner": "synthetic-owner",
                 "view_definition": cutover.canonical_location_definition(old_source),
                 "columns": [{"name": "event_id"}, {"name": "__START_AT"}, {"name": "__END_AT"}]}
        change = cutover.consumer_change(table, {"privilege_assignments": []}, table["full_name"],
                                         new_source, old_source,
                                         definition_factory=cutover.canonical_location_definition)
        self.assertIn(new_source, change["apply_sql"])
        self.assertIn("event_ts AS __START_AT", change["apply_sql"])
        self.assertEqual(change["rollback_sql"], f"ALTER VIEW {table['full_name']} AS {table['view_definition']}")
        with self.assertRaises(ValueError):
            cutover.consumer_change({**table, "view_definition": table["view_definition"].replace(
                "'A01_ADMIT'", "'a01_admit'")}, {"privilege_assignments": []}, table["full_name"],
                new_source, old_source, definition_factory=cutover.canonical_location_definition)

    def test_paused_job_does_not_certify_an_active_direct_pipeline(self):
        pipeline_id = cutover.LEGACY_PIPELINE_ID
        spec = {"catalog": "workspace", "schema": "careflow360"}
        idle = {"pipeline_id": pipeline_id, "state": "IDLE", "spec": spec}
        complete = {"updates": [{"state": "COMPLETED", "full_refresh": False, "update_id": "retained"}]}
        for readback, updates in (
            ({**idle, "state": "RUNNING"}, complete),
            ({**idle, "pipeline_id": "unrelated"}, complete),
            (idle, {"updates": [{"state": "RUNNING", "full_refresh": False, "update_id": "new"}]}),
            (idle, {"updates": [{"state": "COMPLETED", "full_refresh": True, "update_id": "new"}]}),
        ):
            with self.subTest(readback=readback, updates=updates), self.assertRaises(ValueError):
                cutover.latest_completed_update(lambda *cmd: readback if cmd[1] == "get" else updates, pipeline_id)
        self.assertEqual(cutover.latest_completed_update(lambda *cmd: idle if cmd[1] == "get" else complete,
                                                         pipeline_id), (spec, "retained"))

    def test_receipt_reader_rejects_duplicate_and_oversized_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "receipt.json"
            source.write_text('{"proof": {"version": 1, "version": 2}}')
            with self.assertRaisesRegex(ValueError, "Duplicate key"):
                cutover.read_receipt(source)
            source.write_bytes(b" " * 65537)
            with self.assertRaisesRegex(ValueError, "exceeds 64 KiB"):
                cutover.read_receipt(source)

    def test_complete_preparation_makes_only_reads_and_preserves_inverse_definitions(self):
        first, second = receipt(), receipt()
        now = datetime.now(timezone.utc)
        first["verified_at"] = (now - timedelta(minutes=2)).isoformat()
        second["verified_at"] = (now - timedelta(minutes=1)).isoformat()
        second["candidate_update_id"] = "33333333-3333-3333-3333-333333333333"
        commands = []
        drift_target = "workspace.careflow360_silver.patient_location_history"
        drift = None
        consumer_reads = 0

        def response(command, **options):
            nonlocal consumer_reads
            commands.append(command)
            if command[1:3] == ["jobs", "get"]:
                value = {"job_id": 484367296292508, "settings": {"schedule": {"pause_status": "PAUSED"},
                         "tasks": [{"task_key": "refresh_lakehouse", "pipeline_task": {
                             "pipeline_id": cutover.LEGACY_PIPELINE_ID}}]}}
            elif command[1:3] == ["pipelines", "list-updates"]:
                update_id = "legacy-update" if command[3] == cutover.LEGACY_PIPELINE_ID else second["candidate_update_id"]
                value = {"updates": [{"update_id": update_id, "state": "COMPLETED", "full_refresh": False}]}
            elif command[1:3] == ["pipelines", "get"]:
                legacy = command[3] == cutover.LEGACY_PIPELINE_ID
                value = {"pipeline_id": command[3], "state": "IDLE", "spec": {
                    "catalog": "workspace", "schema": "careflow360" if legacy else second["candidate_schema"],
                    "configuration": {} if legacy else {"careflow.streaming_state_profile": "isolated_v2",
                                                         "careflow.bronze_source_schema": "careflow360"}}}
            elif command[1:3] == ["api", "get"]:
                self.assertIn("/api/2.2/jobs/runs/list?job_id=484367296292508&active_only=true", command[3])
                value = {"runs": [], "has_more": False}
            elif command[1:3] == ["api", "post"]:
                self.assertEqual(command[3], "/api/2.0/sql/statements")
                self.assertTrue(json.loads(options["input"])["statement"].startswith("DESCRIBE HISTORY "))
                value = {"statement_id": "55555555-5555-5555-5555-555555555555", "status": {"state": "SUCCEEDED"},
                         "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1},
                         "result": {"data_array": [["5"]]}}
            elif command[1:3] == ["grants", "get"]:
                value = {}
                if command[4] == drift_target and consumer_reads == 2 and drift == "grants":
                    value = {"privilege_assignments": [{"principal":"different-principal","privileges":["SELECT"]}]}
            elif command[1:3] == ["tables", "get"]:
                destination = command[3]
                layer = "silver" if ".careflow360_silver." in destination else "gold"
                name = destination.split(".")[-1]
                definition = (cutover.canonical_location_definition("workspace.careflow360.silver_adt")
                              if name == "patient_location_history" else
                              f"SELECT event_id FROM workspace.careflow360.{layer}_{name}")
                value = {"full_name": destination, "table_type": "VIEW", "table_id": f"id-{name}",
                         "owner": "synthetic-owner", "view_definition": definition,
                         "columns": [{"name": "event_id", "type_text": "string"}]}
                if destination == drift_target:
                    consumer_reads += 1
                    if consumer_reads == 2 and drift == "owner":
                        value["owner"] = "changed-owner"
                    if consumer_reads == 2 and drift == "identity":
                        value["table_id"] = "recreated-view"
                    if consumer_reads == 2 and drift == "schema":
                        value["columns"][0]["type_text"] = "bigint"
                    if consumer_reads == 2 and drift == "definition":
                        value["view_definition"] += "\n;"
            else:
                self.fail(f"Unexpected or mutating command: {command}")
            return SimpleNamespace(stdout=json.dumps(value))

        with tempfile.TemporaryDirectory() as directory:
            paths = [Path(directory) / name for name in ("first.json", "second.json", "plan.json")]
            for path, evidence in zip(paths, (first, second)):
                path.write_text(json.dumps(evidence))
            arguments = ["prepare", "--warehouse-id", "synthetic-warehouse", "--job-id", "484367296292508",
                         "--first-verification", str(paths[0]), "--second-verification", str(paths[1]),
                         "--output", str(paths[2])]
            with patch.object(sys, "argv", arguments), patch.object(cutover.subprocess, "run", side_effect=response):
                cutover.main()
            plan = json.loads(paths[2].read_text(encoding="utf-8"))
            # On Windows, file permissions don't work the same as Unix
            try:
                import platform
                if platform.system() != "Windows":
                    self.assertEqual(paths[2].stat().st_mode & 0o777, 0o600)
            except ImportError:
                self.assertEqual(paths[2].stat().st_mode & 0o777, 0o600)
            self.assertEqual(plan["legacy_update_id"], "legacy-update")
            self.assertTrue(all(not view["grants"] for view in plan["changes"]))
            self.assertEqual(plan["state"], "PREPARED_REQUIRES_LIVE_ACCEPTANCE")
            self.assertEqual(len(plan["changes"]), len(verification.OUTPUTS) + 1)
            self.assertEqual(plan["rollback_order"], [item["view"] for item in reversed(plan["changes"])])
            self.assertTrue(all(item["rollback_sql"].endswith(item["before_definition"])
                                for item in plan["changes"]))
            self.assertEqual(consumer_reads, 2)
            for drift in ("owner", "identity", "schema", "definition", "grants"):
                with self.subTest(drift=drift):
                    paths[2].unlink(missing_ok=True)
                    consumer_reads = 0
                    with (patch.object(sys, "argv", arguments),
                          patch.object(cutover.subprocess, "run", side_effect=response),
                          self.assertRaisesRegex(ValueError, "changed during preparation")):
                        cutover.main()
                    self.assertFalse(paths[2].exists())
        self.assertGreater(len(commands), 30)


if __name__ == "__main__":
    unittest.main()
