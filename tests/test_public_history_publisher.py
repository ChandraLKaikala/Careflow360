"""Regression tests for replay-safe public history writes."""
from datetime import datetime, timedelta, timezone
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from public_data import publish_history as publisher


class HistoryPublicationTest(unittest.TestCase):
    def setUp(self):
        self.started = datetime.now(timezone.utc).isoformat()

    def test_bad_history_receipts_fail_before_upload(self):
        now = datetime.now(timezone.utc)
        with patch.object(publisher, "file_digest") as digest:
            for rows in (True, None, 0, -1, "1", 1.5, publisher.MAX_ROWS + 1):
                with self.subTest(rows=rows), self.assertRaises(ValueError):
                    publisher.publish(None, "a" * 40, "b" * 64, rows, self.started)
            for stamp in ("bad", now.replace(tzinfo=None).isoformat(),
                          (now - timedelta(minutes=31)).isoformat(), (now + timedelta(minutes=1)).isoformat()):
                with self.subTest(stamp=stamp), self.assertRaises(ValueError):
                    publisher.publish(None, "a" * 40, "b" * 64, 1, stamp)
            digest.assert_not_called()

    def test_merge_uses_stable_key_and_changes_only(self):
        columns = ("source_key", "price", "reference_date")
        with patch.object(publisher, "history", SimpleNamespace(METADATA_COLUMNS=("reference_date",))):
            sql = publisher.merge_sql("isolated.observations", "source_rows", columns, "source_key")
        self.assertIn("ON dst.source_key = src.source_key", sql)
        self.assertIn("WHEN MATCHED AND (NOT (dst.price <=> src.price))", sql)
        self.assertNotIn("dst.reference_date <=>", sql)
        self.assertIn("WHEN NOT MATCHED THEN INSERT", sql)
        self.assertNotIn("NOT MATCHED BY SOURCE", sql)

    def test_incomplete_parquet_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "batch.parquet"
            file.write_bytes(b"PAR1 payload")
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                publisher.file_digest(file)

    def test_mismatched_revision_is_rejected_before_network(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(publisher.refresh, "statement") as sql:
            file = Path(directory) / "batch.parquet"
            with self.assertRaises(ValueError):
                publisher.publish(file, "invalid", "missing", 1, self.started)
            sql.assert_not_called()

    def test_magic_only_is_not_a_parquet_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            for data in (b"PAR1", b"PAR1PAR1"):
                path.write_bytes(data)
                with self.assertRaises(ValueError):
                    publisher.file_digest(path)

    def test_invalid_attempt_and_metadata_stop_before_workspace_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            with (
                patch.object(publisher.refresh, "statement") as sql,
                patch.dict(os.environ, {"GITHUB_RUN_ID": "invalid", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "run attempt"):
                    publisher.publish(path, "a" * 40, digest, 1, self.started)
                with patch.object(publisher.history, "METADATA_COLUMNS", ("missing",), create=True):
                    with self.assertRaisesRegex(ValueError, "metadata contract"):
                        publisher.publish(path, "a" * 40, digest, 1, self.started)
                sql.assert_not_called()

    def test_external_delta_cannot_be_adopted_using_only_a_marker(self):
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            with (
                patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "EXTERNAL"]],
                ]),
                patch.object(publisher, "files_request") as files,
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "Unrecognized public history table"):
                    publisher.publish(path, "a" * 40, digest, 1, self.started)
                files.assert_not_called()

    def test_manifest_rejects_duplicate_unknown_and_oversized_fields(self):
        revision = "a" * 40
        digest = "b" * 64
        valid = json.dumps({"revision": revision, "digest": digest, "rows": 1, "started_at": self.started})
        invalid = (
            valid.replace('"digest"', '"revision": "wrong", "digest"'),
            valid.replace('"digest"', '"unknown": 1, "digest"'),
            valid + " " * 513,
        )
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"RUNNER_TEMP": directory, "GITHUB_SHA": revision,
                                    "GITHUB_REF": "refs/heads/main"}),
            patch.object(publisher, "publish") as publish,
        ):
            receipt = Path(directory) / "public-history.json"
            for contents in invalid:
                receipt.write_text(contents)
                with self.assertRaises(ValueError):
                    publisher.main("publish")
            publish.assert_not_called()
            receipt.write_text(valid)
            os.environ["CDC_HISTORY_DIGEST"] = publisher.hashlib.sha256(receipt.read_bytes()).hexdigest()
            publisher.main("publish")
            publish.assert_called_once_with(receipt.with_suffix(".parquet"), revision, digest, 1, self.started)

    def test_bad_workflow_revision_rejects_fetch_before_upstream_requests(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"RUNNER_TEMP": directory, "GITHUB_SHA": "unversioned",
                                    "GITHUB_REF": "refs/heads/main"}),
            patch.object(publisher.history, "build") as build,
        ):
            with self.assertRaisesRegex(ValueError, "revision or branch"):
                publisher.main("fetch")
            build.assert_not_called()

    def test_existing_keys_are_checked_before_the_merge(self):
        marker = publisher.MARKER
        for matches, can_merge in (([["2", "1"]], False), ([["1", "1"]], True)):
            with self.subTest(matches=matches), tempfile.TemporaryDirectory() as directory:
                responses = [
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                    [["1", "1", "5", "0"]], [["0"]], matches, [], [["1", "1", "0"]],
                ]
                batch = Path(directory) / "batch.parquet"
                batch.write_bytes(b"PAR1fixturePAR1")
                digest = publisher.file_digest(batch)
                with (
                    patch.object(publisher.refresh, "statement", side_effect=responses) as sql,
                    patch.object(publisher, "files_request") as files,
                    patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
                ):
                    if can_merge:
                        publisher.publish(batch, "a" * 40, digest, 1, self.started)
                    else:
                        with self.assertRaisesRegex(ValueError, "duplicate existing history keys"):
                            publisher.publish(batch, "a" * 40, digest, 1, self.started)
                queries = [call.args[0] for call in sql.call_args_list]
                self.assertIn("FULL OUTER JOIN", queries[7])
                self.assertTrue(queries[7].startswith("SELECT count(*)"))
                self.assertEqual(sum("MERGE INTO" in query for query in queries), int(can_merge))
                self.assertEqual(
                    [call.args[0] for call in files.call_args_list],
                    ["PUT", "DELETE"] if can_merge else ["PUT"],
                )

    def test_foreign_workspace_is_rejected_before_upload(self):
        with patch.dict(os.environ, {"DATABRICKS_HOST": "https://example.invalid", "DATABRICKS_TOKEN": "test"}):
            with self.assertRaisesRegex(ValueError, "authorized workspace"):
                publisher.files_request("PUT", "/Volumes/example/project/staging/a.parquet", Path("not-opened"))

    def test_noncanonical_history_keys_are_rejected_before_merge(self):
        for bad_count in ("1", None, True):
            with self.subTest(count=bad_count), tempfile.TemporaryDirectory() as directory:
                batch = Path(directory) / "batch.parquet"
                batch.write_bytes(b"PAR1fixturePAR1")
                digest = publisher.file_digest(batch)
                marker = publisher.MARKER
                with patch.object(publisher.refresh, "statement", side_effect=[[], [[marker]], [],
                        [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]], [["1", "1", "5", bad_count]]]) as sql, patch.object(
                        publisher, "files_request"), patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}):
                    with self.assertRaisesRegex(ValueError, "keys"):
                        publisher.publish(batch, "a" * 40, digest, 1, self.started)
                    self.assertEqual(sql.call_count, 6)

    def test_noncanonical_workflow_attempts_stop_before_workspace_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            batch = Path(directory) / "validated.parquet"
            batch.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(batch)
            for run_id, attempt in (("0", "1"), ("042", "1"), ("42", "0"), ("42", "01")):
                with self.subTest(run_id=run_id, attempt=attempt), patch.dict(os.environ, {
                    "GITHUB_RUN_ID": run_id, "GITHUB_RUN_ATTEMPT": attempt,
                }), patch.object(publisher.refresh, "statement") as sql:
                    with self.assertRaisesRegex(ValueError, "run attempt"):
                        publisher.publish(batch, "a" * 40, digest, 1, self.started)
                    sql.assert_not_called()

    def test_parquet_replace_after_review_blocks_the_upload(self):
        with tempfile.TemporaryDirectory() as directory:
            batch = Path(directory) / "validated.parquet"
            batch.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(batch)
            batch.write_bytes(b"PAR1changedPAR1")
            with patch.dict(os.environ, {
                "DATABRICKS_HOST": publisher.refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
            }), patch.object(publisher, "build_opener") as opener:
                with self.assertRaisesRegex(ValueError, "digest changed"):
                    publisher.files_request("PUT", "/Volumes/example/project/staging/batch.parquet",
                                            batch, expected_digest=digest)
                opener.return_value.open.assert_not_called()

    def test_bad_staged_cdc_attribution_never_reaches_history_merge(self):
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            with (
                patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                    [["1", "1", "30", "0"]], [["1"]],
                ]) as sql,
                patch.object(publisher, "files_request") as files,
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "inconsistent CDC"):
                    publisher.publish(path, "a" * 40, digest, 1, self.started)
                self.assertFalse(any("MERGE INTO" in call.args[0] for call in sql.call_args_list))
                self.assertEqual([call.args[0] for call in files.call_args_list], ["PUT"])
