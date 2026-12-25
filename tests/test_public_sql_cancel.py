"""Public SQL publisher requests cancellation when it loses terminal status."""
import os
import unittest
from unittest.mock import MagicMock, patch

from public_data import refresh


ID = "12345678-1234-1234-1234-123456789abc"


class PublicSqlCancelTests(unittest.TestCase):
    def test_cancel_only_when_terminal_state_is_unknown(self):
        for phase in ("RUNNING", "LOST", "SUCCEEDED", "FAILED"):
            with self.subTest(phase=phase), patch.dict(os.environ, {
                "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
            }), patch.object(refresh.time, "sleep"), patch.object(
                refresh.time, "monotonic", side_effect=iter(range(0, 300, 3)),
            ), patch.object(refresh, "build_opener") as opener:
                request = opener.return_value.open
                response = MagicMock()
                request.return_value = response
                def reply(req, limit, *, timeout):
                    if phase == "LOST" and req.get_method() == "GET":
                        raise OSError("poll interrupted")
                    return {"statement_id": ID, "status": {
                        "state": "RUNNING" if phase == "LOST" else phase,
                    }}
                with patch.object(refresh, "request_json", side_effect=reply):
                    if phase == "SUCCEEDED":
                        self.assertEqual(refresh.statement("SELECT 1"), [])
                    else:
                        with self.assertRaises(OSError if phase == "LOST" else RuntimeError):
                            refresh.statement("SELECT 1")
                if phase in {"RUNNING", "LOST"}:
                    request.assert_called_once()
                    args, kwargs = request.call_args
                    self.assertEqual(args[0].get_method(), "POST")
                    self.assertTrue(args[0].full_url.endswith(f"/{ID}/cancel"))
                    self.assertEqual(kwargs["timeout"], 10)
                else:
                    request.assert_not_called()

    def test_slow_pending_responses_share_one_polling_budget(self):
        import socket

        clock = 100.0
        gaps = []

        def sleep(seconds):
            nonlocal clock
            clock += seconds

        def reply(req, limit, *, timeout=40):
            nonlocal clock
            result = {"statement_id": ID, "status": {"state": "RUNNING"}}
            if req.get_method() == "GET":
                gaps.append(timeout)
                latency = 38
                clock += min(timeout, latency)
                if timeout < latency:
                    raise socket.timeout("poll request reached its budget")
            return result

        with patch.dict(os.environ, {
            "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
        }), patch.object(refresh.time, "sleep", side_effect=sleep), patch.object(
            refresh.time, "monotonic", side_effect=lambda: clock,
        ), patch.object(refresh, "request_json", side_effect=reply), patch.object(
            refresh, "build_opener",
        ) as opener:
            with self.assertRaises(socket.timeout):
                refresh.statement("SELECT 1")
        self.assertEqual(gaps, [40, 40, 35])
        self.assertEqual(clock, 220)
        self.assertTrue(opener.return_value.open.call_args.args[0].full_url.endswith(f"/{ID}/cancel"))


class PublicSqlEvidenceTests(unittest.TestCase):
    def test_transport_rejects_duplicate_and_nonfinite_json(self):
        for payload in (b'{"state":"FAILED","state":"SUCCEEDED"}', b'{"rows":NaN}', b'{"rows":Infinity}'):
            with self.subTest(payload=payload), patch.object(refresh, "build_opener") as factory:
                response = factory.return_value.open.return_value.__enter__.return_value
                response.status = 200
                response.read.return_value = payload
                with self.assertRaises(ValueError):
                    refresh.request_json(object(), 1024)

    def test_noncanonical_initial_identifier_is_rejected(self):
        with patch.dict(os.environ, {"DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture"}), patch.object(
                refresh, "request_json", return_value={"statement_id": "-" * 36, "status": {"state": "SUCCEEDED"}}):
            with self.assertRaisesRegex(ValueError, "statement ID"):
                refresh.statement("SELECT 1")

    def test_mismatched_or_missing_poll_identity_cannot_report_success(self):
        for poll in ({"statement_id": "12345678-1234-1234-1234-123456789000"}, {}):
            with self.subTest(poll=poll), patch.dict(os.environ, {
                "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
            }), patch.object(refresh.time, "sleep"), patch.object(refresh, "build_opener") as opener, patch.object(
                refresh, "request_json", side_effect=[{"statement_id": ID, "status": {"state": "RUNNING"}},
                    {**poll, "status": {"state": "SUCCEEDED"}}],
            ):
                with self.assertRaisesRegex(RuntimeError, "statement identity"):
                    refresh.statement("SELECT 1")
                self.assertTrue(opener.return_value.open.call_args.args[0].full_url.endswith(f"/{ID}/cancel"))

    def test_result_with_partial_or_contradictory_chunk_evidence_is_rejected(self):
        good_rows = {"data_array": [["1"]], "chunk_index": 0, "row_offset": 0, "row_count": 1}
        good_manifest = {"total_chunk_count": 1, "total_row_count": 1, "truncated": False,
                         "chunks": [{"chunk_index": 0, "row_offset": 0, "row_count": 1}]}
        for manifest, result in (
            ({**good_manifest, "total_chunk_count": 2}, good_rows),
            ({**good_manifest, "total_row_count": 2}, good_rows),
            ({**good_manifest, "truncated": "false"}, good_rows),
            ({**good_manifest, "chunks": [{"chunk_index": 1, "row_offset": 0, "row_count": 1}]}, good_rows),
            (good_manifest, {**good_rows, "row_offset": 1}),
            (good_manifest, {**good_rows, "row_count": True}),
            (good_manifest, {**good_rows, "next_chunk_index": 1}),
            (good_manifest, {**good_rows, "next_chunk_internal_link": "/ignored"}),
            (good_manifest, {**good_rows, "data_array": ["1"]}),
        ):
            with self.subTest(manifest=manifest, result=result), patch.dict(os.environ, {
                "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
            }), patch.object(refresh, "request_json", return_value={"statement_id": ID,
                "status": {"state": "SUCCEEDED"}, "manifest": manifest, "result": result}):
                with self.assertRaises(RuntimeError):
                    refresh.statement("SELECT 1")

    def test_inline_cells_and_schema_agree(self):
        for data, schema in (
            ([[True, "x"]], {"column_count": 2}),
            ([["1"], ["1", "2"]], {"column_count": 1}),
            ([["1"]], {"column_count": 2}),
            ([["1"]], {"column_count": True}),
        ):
            with self.subTest(data=data, schema=schema), self.assertRaisesRegex(RuntimeError, "incomplete"):
                refresh.statement_rows({"result": {"data_array": data}, "manifest": {"schema": schema}})
        self.assertEqual(refresh.statement_rows(
            {"result": {"data_array": [[None, "2"]]}, "manifest": {"schema": {"column_count": 2}}}
        ), [[None, "2"]])

    def test_numeric_overflow_is_not_accepted_as_infinite_evidence(self):
        with patch.object(refresh, "build_opener") as factory:
            response = factory.return_value.open.return_value.__enter__.return_value
            response.status = 200
            response.headers.get_all.return_value = []
            response.read.return_value = b'{"rows":1e400}'
            with self.assertRaisesRegex(ValueError, "Non-finite"):
                refresh.request_json(object(), 1024)
