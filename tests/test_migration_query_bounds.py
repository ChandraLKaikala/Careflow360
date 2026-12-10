"""Offline timeout, cancellation and result-contract checks for the migration verifier."""
import importlib.util
from pathlib import Path
import unittest

PATH = Path(__file__).resolve().parents[1] / "scripts/verify_bounded_state_candidate.py"
SPEC = importlib.util.spec_from_file_location("verify_candidate", PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)
ID = "a" * 32

class QueryBounds(unittest.TestCase):
    def test_successful_pending_query_finishes_without_cancel(self):
        calls = []
        def cli(*args, **kwargs):
            calls.append((args, kwargs))
            if len(calls) == 1:
                return {"statement_id": ID, "status": {"state": "PENDING"}}
            return {"status": {"state": "SUCCEEDED"}, "statement_id": ID,
                    "manifest": {"total_row_count": 1, "total_chunk_count": 1, "truncated": False},
                    "result": {"data_array": [["1"]]}}
        self.assertEqual(MODULE.read_query(cli, "fixture", "SELECT 1", clock=lambda: 0, pause=lambda _: None), [["1"]])
        self.assertEqual(len(calls), 2)

    def test_deadline_cancels_and_does_not_fetch_again(self):
        calls = []
        now = [0]
        def cli(*args, **kwargs):
            calls.append(args)
            return {"statement_id": ID, "status": {"state": "RUNNING"}}
        def pause(seconds):
            now[0] += seconds
        with self.assertRaises(TimeoutError):
            MODULE.read_query(cli, "fixture", "SELECT 1", clock=lambda: now[0], pause=pause, timeout=1)
        self.assertEqual(calls[-1][-1], f"/api/2.0/sql/statements/{ID}/cancel")
        self.assertEqual(len(calls), 2)

    def test_polling_failure_cancels_and_preserves_exception(self):
        calls = []
        def cli(*args, **kwargs):
            calls.append(args)
            if len(calls) == 1:
                return {"statement_id": ID, "status": {"state": "RUNNING"}}
            raise RuntimeError("fixture polling failure")
        with self.assertRaisesRegex(RuntimeError, "fixture polling failure"):
            MODULE.read_query(cli, "fixture", "SELECT 1", clock=lambda: 0, pause=lambda _: None)
        self.assertTrue(calls[-1][-1].endswith("/cancel"))

    def test_malformed_poll_response_cancels_last_known_unfinished_statement(self):
        for response in ({}, {"status": {}}, {"status": None}, {"status": {"state": "UNKNOWN"}}):
            with self.subTest(response=response):
                calls = []

                def cli(*args, **kwargs):
                    calls.append(args)
                    if len(calls) == 1:
                        return {"statement_id": ID, "status": {"state": "RUNNING"}}
                    return response

                with self.assertRaisesRegex(RuntimeError, "Invalid verification statement status"):
                    MODULE.read_query(cli, "fixture", "SELECT 1", clock=lambda: 0, pause=lambda _: None)
                self.assertEqual(len(calls), 3)
                self.assertEqual(calls[-1], ("api", "post", f"/api/2.0/sql/statements/{ID}/cancel"))

    def test_terminal_failure_does_not_attempt_cancellation(self):
        calls = []

        def cli(*args, **kwargs):
            calls.append(args)
            if len(calls) == 1:
                return {"statement_id": ID, "status": {"state": "RUNNING"}}
            return {"status": {"state": "FAILED"}}

        with self.assertRaisesRegex(RuntimeError, "did not succeed"):
            MODULE.read_query(cli, "fixture", "SELECT 1", clock=lambda: 0, pause=lambda _: None)
        self.assertEqual(len(calls), 2)

    def test_invalid_or_missing_result_fails_closed(self):
        with self.assertRaisesRegex(RuntimeError, "Missing inline"):
            MODULE.read_query(lambda *a, **k: {"status": {"state": "SUCCEEDED"}}, "fixture", "SELECT 1")
        with self.assertRaisesRegex(RuntimeError, "identity"):
            MODULE.read_query(lambda *a, **k: {"statement_id": "../../wrong", "status": {"state": "RUNNING"}}, "fixture", "SELECT 1")

    def test_incomplete_result_and_changed_statement_fail_closed(self):
        base = {"total_row_count": 1, "total_chunk_count": 1, "truncated": False}
        for manifest, result in ((None, {"data_array": [["1"]]}),
                ({**base, "total_row_count": 2}, {"data_array": [["1"]]}),
                ({**base, "truncated": True}, {"data_array": [["1"]]}),
                ({**base, "total_chunk_count": 2}, {"data_array": [["1"]]}),
                (base, {"data_array": [["1"]], "next_chunk_internal_link": "/next"})):
            with self.subTest(manifest=manifest, result=result):
                response = {"status": {"state": "SUCCEEDED"}, "manifest": manifest, "result": result}
                with self.assertRaisesRegex(RuntimeError, "Incomplete migration"):
                    MODULE.read_query(lambda *a, **k: response, "fixture", "SELECT 1")
        calls = []
        def cli(*args, **kwargs):
            calls.append(args)
            if len(calls) == 1:
                return {"statement_id": ID, "status": {"state": "RUNNING"}}
            return {"statement_id": "b" * 32, "status": {"state": "SUCCEEDED"}}
        with self.assertRaisesRegex(RuntimeError, "identity changed"):
            MODULE.read_query(cli, "fixture", "SELECT 1", clock=lambda: 0, pause=lambda _: None)
        self.assertTrue(calls[-1][-1].endswith(f"/{ID}/cancel"))

if __name__ == "__main__":
    unittest.main()
