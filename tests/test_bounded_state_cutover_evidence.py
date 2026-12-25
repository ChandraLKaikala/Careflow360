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
import uuid


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import verify_bounded_state_candidate as verification
import prepare_bounded_state_cutover as cutover


NOW = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
PRESENTATION = {"catalog": "workspace", "pipeline_schema": "careflow360",
                "silver_schema": "careflow360_silver", "gold_schema": "careflow360_gold"}


def output_metadata(table):
    """Generated UC metadata, independent of the live workspace."""
    schema, name = table.split(".")[1:]
    candidate = schema == "careflow_probe_state_v2"
    history_view = schema == "careflow360_silver"
    streaming = name in {*(f"silver_{stream}" for stream in verification.STREAMS),
                         "silver_patient_location_history"}
    table_type = "VIEW" if history_view else "STREAMING_TABLE" if streaming else "MATERIALIZED_VIEW"
    columns = [{"name": "event_id", "type_text": "string"}]
    if name.endswith("patient_location_history"):
        endpoint = "timestamp" if history_view else "struct<event_ts:timestamp,adt_precedence:int,event_id:string>"
        columns += [{"name": field, "type_text": endpoint} for field in ("__START_AT", "__END_AT")]
    result = {"full_name": table, "table_id": str(uuid.uuid5(uuid.NAMESPACE_URL, table)),
              "table_type": table_type, "columns": columns}
    if history_view:
        result["view_definition"] = cutover.canonical_location_definition("workspace.careflow360.silver_adt")
    else:
        result.update(data_source_format="DELTA", pipeline_id=("11111111-1111-1111-1111-111111111111"
                      if candidate else cutover.LEGACY_PIPELINE_ID))
    return result


def output_evidence():
    tables = [f"workspace.{schema}.{name}" for schema in ("careflow360", "careflow_probe_state_v2")
              for name in verification.OUTPUTS]
    tables += ["workspace.careflow_probe_state_v2.silver_patient_location_history",
               "workspace.careflow360_silver.patient_location_history"]
    result = {}
    for table in tables:
        metadata = output_metadata(table)
        item = {key: metadata[key] for key in ("table_id", "table_type")}
        item["schema_sha256"] = verification.canonical_digest(
            [[field["name"], field["type_text"]] for field in metadata["columns"]])
        if metadata["table_type"] == "VIEW":
            item["definition_sha256"] = verification.canonical_digest(metadata["view_definition"])
        else:
            item["pipeline_id"] = metadata["pipeline_id"]
            if metadata["table_type"] == "STREAMING_TABLE":
                item["version"] = 5
        result[table] = item
    return result


def bound_job():
    return {"job_id": 484367296292508, "settings": {
        "schedule": {"pause_status": "PAUSED", "quartz_cron_expression": "0 0 2 * * ?", "timezone_id": "UTC"},
        "tasks": [
            {"task_key": "refresh_lakehouse", "pipeline_task": {
                "pipeline_id": cutover.LEGACY_PIPELINE_ID, "full_refresh": False}},
            {"task_key": "create_presentation_views", "notebook_task": {
                "notebook_path": "/reviewed/src/notebooks/03_create_views.py", "base_parameters": dict(PRESENTATION)}},
            {"task_key": "generate_sample_events", "notebook_task": {
                "notebook_path": "/reviewed/src/notebooks/01_generate_sample_data.py",
                "base_parameters": {"catalog": "workspace", "schema": "careflow360", "volume": "landing"}}},
            *({"task_key": key} for key in ("create_policy_docs",
                                            "train_triage_model", "validate_project", "maintenance")),
        ],
    }}


def receipt():
    return {
        "format_version": 4, "verification_status": "PASS",
        "cdc_integrity": {"eligible": 20, "distinct_events": 20, "missing_intervals": 0},
        "verified_at": (NOW - timedelta(minutes=2)).isoformat(),
        "catalog": "workspace", "live_schema": "careflow360",
        "live_silver_schema": "careflow360_silver", "candidate_schema": "careflow_probe_state_v2",
        "candidate_pipeline_id": "11111111-1111-1111-1111-111111111111",
        "candidate_update_id": "22222222-2222-2222-2222-222222222222",
        "legacy_pipeline_id": cutover.LEGACY_PIPELINE_ID,
        "legacy_update_id": "88888888-8888-8888-8888-888888888888",
        "source_versions": {stream: 5 for stream in verification.STREAMS},
        "source_table_ids": {stream: f"{index:08d}-1111-1111-1111-111111111111"
                             for index, stream in enumerate(verification.STREAMS, 1)},
        "pipeline_spec_sha256": {
            "legacy": verification.canonical_digest({"catalog": "workspace", "schema": "careflow360", "continuous": False, "serverless": True, "configuration": {}}),
            "candidate": verification.canonical_digest({"catalog": "workspace", "schema": "careflow_probe_state_v2", "continuous": False, "serverless": True,
                "configuration": {"careflow.schema": "careflow_probe_state_v2", "careflow.streaming_state_profile": "isolated_v2", "careflow.bronze_source_schema": "careflow360"}}),
        },
        "reviewed_source_sha256": verification.reviewed_source_manifest(),
        "output_snapshots": output_evidence(),
        "event_ids": {stream: {"repeated": 0, "conflicting": 0} for stream in verification.STREAMS},
        "outputs": {name: {"live": 20, "candidate": 20, "live_only": 0, "candidate_only": 0}
                    for name in (*verification.OUTPUTS, "normalized_cdc")},
    }


class CutoverEvidenceTests(unittest.TestCase):
    def test_cdc_history_requires_a_nonempty_one_to_one_adt_match(self):
        for n in (0, 19, 21):
            bad = receipt()
            bad["outputs"]["normalized_cdc"].update(live=n, candidate=n)
            with self.subTest(n=n), self.assertRaises(ValueError):
                verification.validate_receipt(bad, now=NOW)

    def test_full_sequence_evidence_cannot_be_missing_duplicated_or_invalid(self):
        for key, value in (("eligible", 0), ("eligible", 19), ("distinct_events", 19),
                           ("missing_intervals", 1), ("missing_intervals", False)):
            bad = receipt()
            bad["cdc_integrity"][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                verification.validate_receipt(bad, now=NOW)
        for version in (3, 4):
            bad = receipt()
            bad["format_version"] = version
            del bad["cdc_integrity"]
            with self.assertRaises(ValueError):
                verification.validate_receipt(bad, now=NOW)

    def test_receipt_requires_compared_output_identities_and_versions(self):
        incomplete = receipt()
        del incomplete["output_snapshots"]
        with self.assertRaises(ValueError):
            verification.validate_receipt(incomplete, now=NOW)

    def test_output_receipt_rejects_aliases_missing_types_versions_and_ownership(self):
        stream = "workspace.careflow_probe_state_v2.silver_triage"
        materialized = "workspace.careflow_probe_state_v2.gold_patient_360"
        view = "workspace.careflow360_silver.patient_location_history"
        mutations = (
            (stream, "version", -1), (stream, "version", True), (stream, "version", 5.0),
            (stream, "schema_sha256", "missing"),
            (stream, "table_id", receipt()["source_table_ids"]["adt"]),
            (materialized, "table_type", "MANAGED"),
            (materialized, "pipeline_id", cutover.LEGACY_PIPELINE_ID),
            (view, "definition_sha256", None),
        )
        for table, field, value in mutations:
            invalid = receipt()
            invalid["output_snapshots"][table][field] = value
            with self.subTest(table=table, field=field, value=value), self.assertRaises(ValueError):
                verification.validate_receipt(invalid, now=NOW)
        for mutation in ("old_format", "missing_output", "missing_version", "unsupported_mv_version"):
            invalid = receipt()
            if mutation == "old_format":
                invalid["format_version"] = 2
            elif mutation == "missing_output":
                del invalid["output_snapshots"][materialized]
            elif mutation == "missing_version":
                del invalid["output_snapshots"][stream]["version"]
            else:
                invalid["output_snapshots"][materialized]["version"] = 5
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                verification.validate_receipt(invalid, now=NOW)

    def test_repeat_allows_only_forward_candidate_versions_with_equal_output_evidence(self):
        first, second = receipt(), receipt()
        second["verified_at"] = (NOW - timedelta(minutes=1)).isoformat()
        second["candidate_update_id"] = "33333333-3333-3333-3333-333333333333"
        candidate = "workspace.careflow_probe_state_v2.silver_triage"
        second["output_snapshots"][candidate]["version"] = 6
        verification.validate_repeat(first, second, now=NOW)
        for name, field, value in (
            ("workspace.careflow360.silver_triage", "version", 6),
            (candidate, "version", 4),
            (candidate, "table_id", "99999999-9999-9999-9999-999999999999"),
            (candidate, "schema_sha256", "a" * 64),
            ("workspace.careflow_probe_state_v2.gold_patient_360", "table_id", "99999999-9999-9999-9999-999999999999"),
            ("workspace.careflow360_silver.patient_location_history", "definition_sha256", "a" * 64),
        ):
            invalid = copy.deepcopy(second)
            invalid["output_snapshots"][name][field] = value
            with self.subTest(table=name, field=field), self.assertRaises(ValueError):
                verification.validate_repeat(first, invalid, now=NOW)

    def test_sql_equivalence_preserves_identifier_and_alias_boundaries(self):
        table = {"full_name": "workspace.careflow360_gold.patient_360", "table_type": "VIEW",
                 "table_id": "synthetic-view", "owner": "synthetic-owner",
                 "columns": [{"name": "patient_id", "type_text": "string"}]}
        for definition in ("SELECT patient_ id FROM workspace.careflow360.gold_patient_360",
                           "SELECT `patient_ id` FROM workspace.careflow360.gold_patient_360"):
            with self.subTest(definition=definition), self.assertRaises(ValueError):
                cutover.consumer_change({**table, "view_definition": definition}, {}, table["full_name"],
                    "workspace.careflow_probe_state_v2.gold_patient_360",
                    "workspace.careflow360.gold_patient_360")
        valid = {**table, "view_definition": " select\n`patient_id`\tfrom WORKSPACE . careflow360 . gold_patient_360 ; "}
        change = cutover.consumer_change(valid, {}, table["full_name"],
            "workspace.careflow_probe_state_v2.gold_patient_360", "workspace.careflow360.gold_patient_360")
        self.assertEqual(change["before_definition"], valid["view_definition"])
        self.assertTrue(change["rollback_sql"].endswith(valid["view_definition"]))

    def test_repeat_binds_physical_sources_and_legacy_update(self):
        first = receipt()
        first.update(
            source_table_ids={stream: f"{index:08d}-1111-1111-1111-111111111111"
                              for index, stream in enumerate(verification.STREAMS, 1)},
            legacy_pipeline_id=cutover.LEGACY_PIPELINE_ID,
            legacy_update_id="88888888-8888-8888-8888-888888888888",
        )
        second = copy.deepcopy(first)
        second["verified_at"] = (NOW - timedelta(minutes=1)).isoformat()
        second["candidate_update_id"] = "33333333-3333-3333-3333-333333333333"
        for key, changed in (
            ("source_table_ids", {**first["source_table_ids"],
                                  "adt": "99999999-9999-9999-9999-999999999999"}),
            ("legacy_update_id", "99999999-9999-9999-9999-999999999999"),
        ):
            with self.subTest(field=key), self.assertRaises(ValueError):
                verification.validate_repeat(first, {**second, key: changed}, now=NOW)

    def test_receipt_rejects_missing_physical_or_legacy_identity(self):
        valid = receipt()
        valid.update(
            source_table_ids={stream: f"{index:08d}-1111-1111-1111-111111111111"
                              for index, stream in enumerate(verification.STREAMS, 1)},
            legacy_pipeline_id=cutover.LEGACY_PIPELINE_ID,
            legacy_update_id="88888888-8888-8888-8888-888888888888",
        )
        for field in ("source_table_ids", "legacy_pipeline_id", "legacy_update_id"):
            incomplete = {key: value for key, value in valid.items() if key != field}
            with self.subTest(field=field), self.assertRaises(ValueError):
                verification.validate_receipt(incomplete, now=NOW)
        with self.assertRaises(ValueError):
            verification.validate_receipt(
                {**valid, "candidate_pipeline_id": cutover.LEGACY_PIPELINE_ID}, now=NOW)

    def test_only_the_actual_paused_bound_job_can_establish_a_freeze(self):
        candidate = "11111111-1111-1111-1111-111111111111"
        job = bound_job()
        cutover.validate_bound_job(job, cutover.BOUND_JOB_ID, candidate, expected_presentation=PRESENTATION)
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
                cutover.validate_bound_job(*arguments, expected_presentation=PRESENTATION)

    def test_preparation_cannot_redirect_or_guess_consumer_schemas(self):
        candidate = "11111111-1111-1111-1111-111111111111"
        for mutation in ("missing", "wrong_gold", "wrong_notebook", "job_override", "duplicate_override"):
            job = bound_job()
            notebook = job["settings"]["tasks"][1]["notebook_task"]
            if mutation == "missing":
                del notebook["base_parameters"]
            elif mutation == "wrong_gold":
                notebook["base_parameters"]["gold_schema"] = "unrelated_schema"
            elif mutation == "wrong_notebook":
                notebook["notebook_path"] = "/unreviewed/another_notebook"
            elif mutation == "job_override":
                job["settings"]["parameters"] = [{"name": "gold_schema", "default": "unrelated_schema"}]
            else:
                job["settings"]["parameters"] = [{"name": "gold_schema", "default": "careflow360_gold"}] * 2
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                cutover.validate_bound_job(job, cutover.BOUND_JOB_ID, candidate, expected_presentation=PRESENTATION)
        with self.assertRaises(ValueError):
            cutover.validate_bound_job(bound_job(), cutover.BOUND_JOB_ID, candidate,
                                       expected_presentation={**PRESENTATION, "gold_schema": "unrelated_schema"})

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
        spec = {"catalog": "workspace", "schema": "careflow360", "continuous": False, "serverless": True}
        idle = {"pipeline_id": pipeline_id, "state": "IDLE", "spec": spec}
        update_id = "22222222-2222-2222-2222-222222222222"
        valid = {"state": "COMPLETED", "full_refresh": False, "update_id": update_id, "pipeline_id": pipeline_id}
        complete = {"updates": [valid]}
        for readback, updates in (
            ({**idle, "state": "RUNNING"}, complete),
            ({**idle, "pipeline_id": "unrelated"}, complete),
            ({**idle, "spec": {**spec, "continuous": True}}, complete),
            ({**idle, "spec": {**spec, "serverless": False}}, complete),
            *((idle, {"updates": [{**valid, **invalid}]}) for invalid in (
                {"state": "RUNNING"}, {"full_refresh": True}, {"pipeline_id": "wrong"},
                {"update_id": "garbage"}, {"test_only": True}, {"validate_only": True},
                {"mode": "TEST"}, {"reset_checkpoint_selection": ["bronze_adt"]},
            )),
        ):
            with self.subTest(readback=readback, updates=updates), self.assertRaises(ValueError):
                cutover.latest_completed_update(lambda *cmd: readback if cmd[1] == "get" else updates, pipeline_id)
        self.assertEqual(cutover.latest_completed_update(lambda *cmd: idle if cmd[1] == "get" else complete,
                                                         pipeline_id), (spec, update_id))

    def test_receipt_reader_rejects_duplicate_and_oversized_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "receipt.json"
            source.write_text('{"proof": {"version": 1, "version": 2}}')
            with self.assertRaisesRegex(ValueError, "Duplicate key"):
                cutover.read_receipt(source)
            source.write_text('{"proof": NaN}')
            with self.assertRaisesRegex(ValueError, "Non-finite"):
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
                value = bound_job()
            elif command[1:3] == ["pipelines", "list-updates"]:
                update_id = second["legacy_update_id"] if command[3] == cutover.LEGACY_PIPELINE_ID else second["candidate_update_id"]
                value = {"updates": [{"update_id": update_id, "pipeline_id": command[3], "state": "COMPLETED", "full_refresh": False}]}
            elif command[1:3] == ["pipelines", "get"]:
                legacy = command[3] == cutover.LEGACY_PIPELINE_ID
                value = {"pipeline_id": command[3], "state": "IDLE", "spec": {
                    "catalog": "workspace", "schema": "careflow360" if legacy else second["candidate_schema"], "continuous": False, "serverless": True,
                    "configuration": {} if legacy else {"careflow.schema": second["candidate_schema"], "careflow.streaming_state_profile": "isolated_v2",
                                                         "careflow.bronze_source_schema": "careflow360"}}}
            elif command[1:3] == ["api", "get"]:
                self.assertIn("/api/2.2/jobs/runs/list?job_id=484367296292508&active_only=true", command[3])
                value = {"runs": [], "has_more": False}
            elif command[1:3] == ["api", "post"]:
                self.assertEqual(command[3], "/api/2.0/sql/statements")
                self.assertTrue(json.loads(options["input"])["statement"].startswith("DESCRIBE HISTORY "))
                statement = json.loads(options["input"])["statement"]
                version = "6" if drift == "output_version" and ".careflow_probe_state_v2.silver_triage " in statement else "5"
                value = {"statement_id": "55555555-5555-5555-5555-555555555555", "status": {"state": "SUCCEEDED"},
                         "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1},
                         "result": {"data_array": [[version]]}}
            elif command[1:3] == ["grants", "get"]:
                value = {}
                if command[4] == drift_target and consumer_reads == 2 and drift == "grants":
                    value = {"privilege_assignments": [{"principal":"different-principal","privileges":["SELECT"]}]}
            elif command[1:3] == ["tables", "get"]:
                destination = command[3]
                layer = "silver" if ".careflow360_silver." in destination else "gold"
                name = destination.split(".")[-1]
                if name.startswith("bronze_"):
                    value = {"full_name": destination, "table_id": second["source_table_ids"][name[7:]],
                             "data_source_format": "DELTA"}
                    return SimpleNamespace(stdout=json.dumps(value))
                if destination.split(".")[1] in {"careflow360", "careflow_probe_state_v2"}:
                    value = output_metadata(destination)
                    if drift == "output_identity" and destination.endswith("careflow_probe_state_v2.gold_patient_360"):
                        value["table_id"] = "99999999-9999-9999-9999-999999999999"
                    return SimpleNamespace(stdout=json.dumps(value))
                definition = (cutover.canonical_location_definition("workspace.careflow360.silver_adt")
                              if name == "patient_location_history" else
                              f"SELECT event_id FROM workspace.careflow360.{layer}_{name}")
                value = {"full_name": destination, "table_type": "VIEW", "table_id": str(uuid.uuid5(uuid.NAMESPACE_URL, destination)),
                         "owner": "synthetic-owner", "view_definition": definition,
                         "columns": [{"name": "event_id", "type_text": "string"}]}
                if destination == drift_target:
                    value.update(output_metadata(destination))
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
            self.assertEqual(plan["legacy_update_id"], second["legacy_update_id"])
            self.assertTrue(all(not view["grants"] for view in plan["changes"]))
            self.assertEqual(plan["state"], "PREPARED_REQUIRES_LIVE_ACCEPTANCE")
            self.assertEqual(len(plan["changes"]), len(verification.OUTPUTS) + 1)
            self.assertEqual(plan["rollback_order"], [item["view"] for item in reversed(plan["changes"])])
            self.assertTrue(all(item["rollback_sql"].endswith(item["before_definition"])
                                for item in plan["changes"]))
            self.assertEqual(consumer_reads, 4)  # Two snapshots plus two consumer reads.
            cutover.validate_plan(plan)
            # Even a recomputed checksum cannot make a different route, omitted
            # consumer, reordered rollback, or stale receipt an accepted plan.
            for mutation in ("apply", "rollback", "missing", "order", "source", "time"):
                tampered = copy.deepcopy(plan)
                if mutation == "apply":
                    tampered["changes"][0]["apply_sql"] = "DROP TABLE unrelated"
                elif mutation == "rollback":
                    tampered["changes"][0]["rollback_sql"] += " WHERE false"
                elif mutation == "missing":
                    tampered["changes"].pop()
                elif mutation == "order":
                    tampered["rollback_order"].reverse()
                elif mutation == "source":
                    tampered["source_table_ids"]["adt"] = "99999999-9999-9999-9999-999999999999"
                else:
                    tampered["prepared_at"] = (now - timedelta(hours=2)).isoformat()
                tampered["artifact_sha256"] = verification.canonical_digest(
                    {key: value for key, value in tampered.items() if key != "artifact_sha256"})
                with self.subTest(plan_mutation=mutation), self.assertRaises(ValueError):
                    cutover.validate_plan(tampered)
            with patch.object(sys, "argv", ["prepare", "--verify-plan", str(paths[2])]), \
                 patch.object(cutover.subprocess, "run", side_effect=AssertionError("Offline verification must not connect")):
                cutover.main()
            for drift in ("owner", "identity", "schema", "definition", "grants", "output_version", "output_identity"):
                with self.subTest(drift=drift):
                    paths[2].unlink(missing_ok=True)
                    consumer_reads = 0
                    with (patch.object(sys, "argv", arguments),
                          patch.object(cutover.subprocess, "run", side_effect=response),
                          self.assertRaisesRegex(ValueError, "changed (during preparation|after parity verification)")):
                        cutover.main()
                    self.assertFalse(paths[2].exists())
        self.assertGreater(len(commands), 30)


if __name__ == "__main__":
    unittest.main()
