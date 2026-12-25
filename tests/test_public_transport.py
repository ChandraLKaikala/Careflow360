"""Isolated staging and transport regressions for weekly CDC data."""
from email.message import Message
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

from public_data import refresh, publish_history as history


class Transport(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "public-history.parquet"
        env = patch.dict(os.environ, RUNNER_TEMP=tmp.name, GITHUB_SHA="a"*40,
                         GITHUB_REF="refs/heads/main", DATABRICKS_TOKEN="fixture",
                         DATABRICKS_HOST=refresh.WORKSPACE)
        env.start()
        self.addCleanup(env.stop)

    def test_uploaded_bytes_cannot_change_after_hash(self):
        original = b"PAR1trustedPAR1"
        self.path.write_bytes(original)
        digest = history.file_digest(self.path)
        sent = []
        def send(request, **kwargs):
            self.path.write_bytes(b"PAR1changedPAR1")
            sent.append(request.data.read())
            return MagicMock()
        with patch.object(history, "build_opener") as opener:
            opener.return_value.open.side_effect = send
            history.files_request("PUT", "/Volumes/test", self.path, expected_digest=digest)
        self.assertEqual(sent, [original])

    def test_dangling_staging_link(self):
        self.path.symlink_to(self.path.with_suffix(".other"))
        with patch.object(history.history, "build") as build, self.assertRaisesRegex(ValueError, "scratch"):
            history.main("fetch")
        build.assert_not_called()

    def test_existing_staging_link(self):
        original = self.path.with_suffix(".other")
        original.write_bytes(b"PAR1trustedPAR1")
        self.path.symlink_to(original)
        with self.assertRaises(ValueError):
            history.file_digest(self.path)

    def test_length(self):
        with patch.object(refresh, "build_opener") as opener:
            reply = opener.return_value.open.return_value.__enter__.return_value
            reply.status = 200
            reply.read.return_value = b"{}"
            for lengths in ([], ["2"], ["3"], ["2","2"], ["-1"]):
                reply.headers = Message()
                for length in lengths:
                    reply.headers["Content-Length"] = length
                with self.subTest(lengths=lengths):
                    if lengths in ([], ["2"]):
                        self.assertEqual(refresh.request_json(object(), 100), {})
                    else:
                        with self.assertRaises(ValueError):
                            refresh.request_json(object(), 100)

    def test_late_or_contradictory_success(self):
        sid = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
        for late in (True, False):
            clock = [0]
            def answer(request, *args, **kwargs):
                if request.get_method() == "POST":
                    return {"statement_id": sid, "status": {"state": "RUNNING"}}
                status = {"state": "SUCCEEDED"}
                if late:
                    clock[0] = refresh.SQL_POLL_BUDGET_SECONDS + 1
                else:
                    status["error"] = {"message": "failed"}
                return {"statement_id": sid, "status": status, "result": {"data_array": [["1"]]},
                        "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1}}
            with self.subTest(late=late), patch.object(refresh, "request_json", answer), patch.object(
                    refresh.time, "monotonic", lambda: clock[0]), patch.object(refresh.time, "sleep"), patch.object(
                    refresh, "build_opener") as opener, self.assertRaises(RuntimeError):
                refresh.statement("SELECT 1")
            opener.assert_not_called()
