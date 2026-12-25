"""Offline timeout, cancellation and result-contract checks for the migration verifier."""
import importlib.util
from pathlib import Path
import unittest

PATH = Path(__file__).resolve().parents[1] / "scripts/verify_bounded_state_candidate.py"
SPEC = importlib.util.spec_from_file_location("verify_candidate", PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)
ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

class QueryBounds(unittest.TestCase):
    def test_successful_pending_query_finishes_without_cancel(self):
        calls = []
        def cli(*args, **kwargs):
            calls.append((args, kwargs))
            if len(calls) == 1:
                return {"statement_id": ID, "status": {"state": "PENDING"}}
            return {"statement_id": ID, "status": {"state": "SUCCEEDED"},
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
            return {"statement_id": ID, "status": {"state": "FAILED"}}

        with self.assertRaisesRegex(RuntimeError, "did not succeed"):
            MODULE.read_query(cli, "fixture", "SELECT 1", clock=lambda: 0, pause=lambda _: None)
        self.assertEqual(len(calls), 2)

    def test_invalid_or_missing_result_fails_closed(self):
        with self.assertRaisesRegex(RuntimeError, "Missing inline"):
            MODULE.read_query(lambda *a, **k: {"statement_id": ID, "status": {"state": "SUCCEEDED"}}, "fixture", "SELECT 1")
        with self.assertRaisesRegex(RuntimeError, "identity"):
            MODULE.read_query(lambda *a, **k: {"statement_id": "../../wrong", "status": {"state": "RUNNING"}}, "fixture", "SELECT 1")

    def test_invalid_polling_budget_does_not_submit(self):
        for value in (0, -1, True, float("nan"), 301):
            with self.assertRaises(ValueError):
                MODULE.read_query(lambda *a, **k: self.fail("submitted"), "fixture", "SELECT 1", timeout=value)

    def test_changed_statement_identity_cancels_original(self):
        calls = []
        def cli(*args, **kwargs):
            calls.append(args)
            if len(calls) == 1:
                return {"statement_id": ID, "status": {"state": "RUNNING"}}
            return {"statement_id": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "status": {"state": "SUCCEEDED"}, "result": {"data_array": [["1"]]}}
        with self.assertRaisesRegex(RuntimeError, "identity changed"):
            MODULE.read_query(cli, "fixture", "SELECT 1", clock=lambda: 0, pause=lambda _: None)
        self.assertTrue(calls[-1][-1].endswith(ID + "/cancel"))

    def test_missing_or_malformed_id_cannot_certify_success(self):
        completed = {"status": {"state": "SUCCEEDED"},
                     "manifest": {"total_row_count": 1, "total_chunk_count": 1, "truncated": False},
                     "result": {"data_array": [["1"]]}}
        for identity in (None, "-" * 36, "a" * 32):
            with self.subTest(identity=identity), self.assertRaisesRegex(RuntimeError, "identity"):
                MODULE.read_query(lambda *a, **k: {**completed, "statement_id": identity}, "fixture", "SELECT 1")
        calls = []
        def cli(*args, **kwargs):
            calls.append(args)
            if len(calls) == 1:
                return {"statement_id": ID, "status": {"state": "RUNNING"}}
            return completed
        with self.assertRaisesRegex(RuntimeError, "identity changed"):
            MODULE.read_query(cli, "fixture", "SELECT 1", clock=lambda: 0, pause=lambda _: None)
        self.assertTrue(calls[-1][-1].endswith(ID + "/cancel"))

    def test_partial_inline_result_is_not_accepted(self):
        complete = {"total_row_count": 1, "total_chunk_count": 1, "truncated": False}
        inline = {"data_array": [["1"]]}
        for result, manifest in (
            (inline, None),
            (inline, {"total_row_count": 1, "total_chunk_count": 1}),
            (inline, {**complete, "truncated": True}),
            (inline, {**complete, "total_row_count": 2}),
            (inline, {**complete, "total_row_count": True}),
            (inline, {**complete, "total_chunk_count": 2}),
            ({**inline, "next_chunk_index": 1}, complete),
            ({**inline, "next_chunk_internal_link": "/next"}, complete),
            ({"data_array": [1]}, complete),
            ({**inline, "row_offset": 4}, complete),
            ({**inline, "chunk_index": 2}, complete),
            ({**inline, "row_count": 2}, complete),
        ):
            with self.subTest(result=result, manifest=manifest), self.assertRaisesRegex(RuntimeError, "Incomplete"):
                response = {"statement_id": ID, "status": {"state": "SUCCEEDED"}, "result": result, "manifest": manifest}
                MODULE.read_query(lambda *args, **kwargs: response, "fixture", "SELECT 1")

    def test_native_zero_rows_are_distinct_from_missing_inline_metadata(self):
        zero = {"statement_id": ID, "status": {"state": "SUCCEEDED"}, "result": {},
                "manifest": {"total_row_count": 0, "total_chunk_count": 0, "truncated": False}}
        self.assertEqual(MODULE.read_query(lambda *a, **k: zero, "fixture", "SELECT 1 WHERE FALSE"), [])

    def test_exact_chunk_descriptor_and_inline_coordinates_must_agree(self):
        manifest = {"total_row_count": 1, "total_chunk_count": 1, "truncated": False,
                    "chunks": [{"chunk_index": 0, "row_offset": 0, "row_count": 1}]}
        for manifest_delta, result_delta in (
                ({"chunks": []}, {}), ({"chunks": [{"chunk_index": 1, "row_offset": 0, "row_count": 1}]}, {}),
                ({}, {"row_offset": False}), ({}, {"chunk_index": False}),
                ({}, {"external_links": [{"external_link": "unused"}]})):
            response = {"statement_id": ID, "status": {"state": "SUCCEEDED"},
                        "manifest": {**manifest, **manifest_delta},
                        "result": {"data_array": [["1"]], **result_delta}}
            with self.subTest(response=response), self.assertRaisesRegex(RuntimeError, "Incomplete"):
                MODULE.read_query(lambda *a, **k: response, "fixture", "SELECT 1")

    def test_counts_require_nonnegative_exact_integers_and_shape(self):
        self.assertEqual(MODULE.checked_counts(["0", 2], ("a", "b")), {"a": 0, "b": 2})
        for values in ([1], [True, 1], [-1, 1], [1.5, 1], ["1.5", 1], [None, 1]):
            with self.assertRaises(RuntimeError):
                MODULE.checked_counts(values, ("a", "b"))


class NativeEvidence(unittest.TestCase):
    def test_json_exponents_and_nested_duplicate_fields(self):
        import tempfile
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "receipt.json"
            for text in ('{"score":1e999}', '{"records":[{"a":1,"a":0}]}'):
                path.write_text(text)
                with self.subTest(text=text), self.assertRaises(ValueError):
                    MODULE.read_receipt(path)

    def test_idle_proof_requires_complete_typed_metadata(self):
        self.assertTrue(MODULE.idle_history({}))
        for bad in ({"has_more":0}, {"next_page_token":[]}, {"runs":None}, {"runs":[{}]}):
            self.assertFalse(MODULE.idle_history(bad))

    def test_terminal_arrival_outside_budget(self):
        time = [0]
        def late(*args, **kwargs):
            time[0] = 11
            return self.reply([["1"]])
        with self.assertRaises(TimeoutError):
            MODULE.read_query(late, "fixture", "SELECT 1", clock=lambda:time[0], timeout=10)

    def reply(self, rows, **metadata):
        manifest = dict(total_row_count=len(rows), total_chunk_count=1, truncated=False, **metadata)
        return dict(statement_id=ID, status={"state":"SUCCEEDED"}, manifest=manifest, result={"data_array":rows})

    def test_warehouse_projection_and_cell_contract(self):
        for bad in (self.reply([["1"]], format="ARROW_STREAM"),
                    self.reply([["1"]], schema={"column_count":2}),
                    self.reply([["1"]], schema={"column_count":True}),
                    self.reply([["1"]], schema={"column_count":1,"columns":[{"position":1}]}),
                    self.reply([["1"]], schema={"column_count":1,"columns":[]}),
                    self.reply([["1"],["2","3"]]), self.reply([[]]), self.reply([[{}]]),
                    self.reply([["1"]]*101)):
            with self.subTest(bad=bad), self.assertRaises(RuntimeError):
                MODULE.read_query(lambda *a,**kw:bad, "fixture", "SELECT 1")

    def test_counts_are_unique_named_delta_longs(self):
        for values,names in ((["1","2"],["n","n"]),([2**63],["n"]),(["9"*5000],["n"])):
            with self.subTest(names=names), self.assertRaises(RuntimeError):
                MODULE.checked_counts(values,names)


if __name__ == "__main__":
    unittest.main()
