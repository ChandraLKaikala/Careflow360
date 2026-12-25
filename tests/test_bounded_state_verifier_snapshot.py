"""Exercise the real verifier entry point with bounded read-only CLI fixtures."""
from pathlib import Path
import json
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import verify_bounded_state_candidate as verifier
from test_bounded_state_cutover_evidence import output_metadata


class CandidateSnapshotEvidence(unittest.TestCase):
    def run_verification(self, mode):
        source_reads, update_reads, commands = {}, {}, []
        candidate_id = "11111111-1111-1111-1111-111111111111"
        comparison_observed = False

        def response(command, **options):
            nonlocal comparison_observed
            commands.append(command)
            action = command[1:3]
            if action == ["pipelines", "get"]:
                legacy = command[3] == verifier.LEGACY_PIPELINE_ID
                result = {"pipeline_id": command[3], "state": "IDLE", "spec": {
                    "catalog": "workspace", "schema": "careflow360" if legacy else "careflow_probe_state_v2", "continuous": False, "serverless": True,
                    "configuration": {} if legacy else {"careflow.schema": "careflow_probe_state_v2", "careflow.streaming_state_profile": "isolated_v2",
                                                         "careflow.bronze_source_schema": "careflow360"}}}
                if mode == "wrong_effective_catalog":
                    result["spec"]["configuration"]["careflow.catalog"] = "unrelated_catalog"
                elif mode == "wrong_effective_schema" and not legacy:
                    result["spec"]["configuration"]["careflow.schema"] = "different_state_v2"
            elif action == ["pipelines", "list-updates"]:
                pipeline = command[3]
                update_reads[pipeline] = update_reads.get(pipeline, 0) + 1
                update = ("88888888-8888-8888-8888-888888888888" if pipeline == verifier.LEGACY_PIPELINE_ID
                          else "22222222-2222-2222-2222-222222222222")
                if mode == "legacy_changed" and pipeline == verifier.LEGACY_PIPELINE_ID and update_reads[pipeline] > 1:
                    update = "99999999-9999-9999-9999-999999999999"
                result = {"updates": [{"state": "COMPLETED", "full_refresh": False, "update_id": update, "pipeline_id": pipeline}]}
            elif action == ["tables", "get"]:
                table = command[3]
                if ".bronze_" in table:
                    stream = table.rsplit(".bronze_", 1)[1]
                    source_reads[stream] = source_reads.get(stream, 0) + 1
                    identity = f"{verifier.STREAMS.index(stream) + 1:08d}-1111-1111-1111-111111111111"
                    if mode == "source_recreated" and stream == "adt" and source_reads[stream] > 2:
                        identity = "99999999-9999-9999-9999-999999999999"
                    result = {"full_name": table, "table_id": identity, "data_source_format": "DELTA",
                              "columns": [{"name": "event_id", "type_text": "string"},
                                          {"name": "event_ts", "type_text": "timestamp"}]}
                else:
                    result = output_metadata(table)
                    if mode == "output_recreated" and comparison_observed and table.endswith("_state_v2.silver_triage"):
                        result["table_id"] = "99999999-9999-9999-9999-999999999999"
                    if mode == "history_redefined" and comparison_observed and result["table_type"] == "VIEW":
                        result["view_definition"] += "\n;"
            elif action == ["api", "post"]:
                self.assertEqual(command[3], "/api/2.0/sql/statements")
                sql = json.loads(options["input"])["statement"].strip()
                self.assertTrue(sql.startswith(("SELECT", "DESCRIBE HISTORY ", "WITH eligible AS (")))
                if sql.startswith("DESCRIBE HISTORY "):
                    row = ["6"] if (mode == "output_changed" and comparison_observed
                                    and "_state_v2.silver_triage " in sql) else ["5"]
                elif sql.startswith("WITH eligible AS ("):
                    row = {"duplicate_adt": ["2", "1", "0"], "bad_endpoint": ["2", "2", "1"],
                           "ineligible_adt": ["1", "1", "0"]}.get(mode, ["2", "2", "0"])
                elif "count_if(occurrences" in sql:
                    row = ["1", "1"] if mode == "conflict" else ["0", "0"]
                else:
                    row = ["0", "0", "0", "0"] if mode == "empty" else ["2", "2", "0", "0"]
                    if "careflow_probe_state_v2.silver_triage" in sql:
                        comparison_observed = True
                result = {"status": {"state": "SUCCEEDED"},
                          "statement_id": "55555555-5555-5555-5555-555555555555",
                          "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1},
                          "result": {"data_array": [row]}}
            else:
                self.fail(f"Unexpected or mutating CLI action: {action}")
            return SimpleNamespace(stdout=json.dumps(result))

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "verification.json"
            arguments = ["verify", "--warehouse-id", "fixture-warehouse", "--candidate-schema", "careflow_probe_state_v2",
                         "--candidate-pipeline-id", candidate_id, "--output", str(output)]
            if mode == "duplicate_receipt":
                previous = Path(directory) / "previous.json"
                previous.write_text('{"format_version":2,"format_version":2}')
                arguments.extend(["--previous-verification", str(previous)])
            with patch.object(sys, "argv", arguments), patch.object(verifier.subprocess, "run", side_effect=response), \
                 patch("builtins.print"):
                if mode in ("wrong_effective_catalog", "wrong_effective_schema"):
                    with self.assertRaisesRegex(ValueError, "Effective pipeline"):
                        verifier.main()
                    self.assertFalse(output.exists())
                    self.assertFalse(any(command[1:3] == ["api", "post"] for command in commands))
                    return
                if mode in ("source_recreated", "legacy_changed", "output_changed", "output_recreated", "history_redefined"):
                    with self.assertRaisesRegex(RuntimeError, "changed during verification"):
                        verifier.main()
                    self.assertFalse(output.exists())
                    return
                code = verifier.main()
            result = json.loads(output.read_text())
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            if mode == "valid":
                self.assertEqual(code, 0)
                verifier.validate_receipt(result)
                self.assertEqual(len(set(result["source_table_ids"].values())), 4)
            else:
                self.assertEqual(code, 1)
                self.assertEqual(result["verification_status"], "FAIL")
                with self.assertRaises(ValueError):
                    verifier.validate_receipt(result)
            self.assertGreater(len(commands), 25)

    def test_first_complete_comparison_is_private_and_fully_certified(self):
        self.run_verification("valid")

    def test_empty_conflicting_or_duplicate_evidence_cannot_be_a_success_receipt(self):
        for mode in ("empty", "conflict", "duplicate_receipt", "duplicate_adt", "bad_endpoint", "ineligible_adt"):
            with self.subTest(mode=mode):
                self.run_verification(mode)

    def test_same_version_source_replacement_or_legacy_update_change_aborts(self):
        for mode in ("source_recreated", "legacy_changed"):
            with self.subTest(mode=mode):
                self.run_verification(mode)

    def test_output_dml_replacement_or_history_redefinition_aborts(self):
        for mode in ("output_changed", "output_recreated", "history_redefined"):
            with self.subTest(mode=mode):
                self.run_verification(mode)

    def test_effective_spark_routes_must_match_before_reading_data_or_emitting_receipt(self):
        for mode in ("wrong_effective_catalog", "wrong_effective_schema"):
            with self.subTest(mode=mode):
                self.run_verification(mode)


if __name__ == "__main__":
    unittest.main()
