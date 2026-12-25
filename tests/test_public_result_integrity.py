"""Exercise publisher result boundaries with the warehouse's inline JSON shape."""
import os
import unittest
from unittest.mock import patch

from public_data import refresh


class PublicResultIntegrity(unittest.TestCase):
    def read(self, manifest, rows):
        reply = {"statement_id": "12345678-1234-1234-1234-123456789abc",
                 "status": {"state": "SUCCEEDED"}, "manifest": manifest,
                 "result": {"data_array": rows} if rows else {}}
        with patch.dict(os.environ, {"DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture"}), \
                patch.object(refresh, "request_json", return_value=reply):
            return refresh.statement("SELECT 1")

    def test_inline_chunk_evidence_must_match_the_actual_rows(self):
        chunk = {"chunk_index": 0, "row_offset": 0, "row_count": 1}
        manifest = {"total_row_count": 1, "total_chunk_count": 1, "truncated": False,
                    "format": "JSON_ARRAY", "chunks": [chunk]}
        self.assertEqual(self.read(manifest, [["1"]]), [["1"]])
        self.assertEqual(self.read({"total_row_count": 0, "total_chunk_count": 0,
                                    "truncated": False}, []), [])
        for chunks in ([], None, [None], [chunk, chunk], [{}], [dict(chunk, row_count=True)],
                       [dict(chunk, chunk_index=1)], [dict(chunk, row_offset=1)], [dict(chunk, row_count=2)]):
            with self.subTest(chunks=chunks), self.assertRaises(RuntimeError):
                self.read(dict(manifest, chunks=chunks), [["1"]])

    def test_inline_schema_must_match_projection_order_and_width(self):
        base = {"total_row_count": 1, "total_chunk_count": 1, "truncated": False}
        columns = [{"position": 0}, {"position": 1}]
        rows = [["1", None]]
        self.assertEqual(self.read(dict(base, schema={"column_count": 2, "columns": columns}), rows), rows)
        for fields in ([], [None, None], columns[::-1], columns[:1], columns * 2,
                       [{"position": False}, {"position": 1}], [{"position": 0}] * 2):
            with self.subTest(fields=fields), self.assertRaises(RuntimeError):
                self.read(dict(base, schema={"column_count": 2, "columns": fields}), rows)
        for change, data in (({"format": "ARROW_STREAM"}, rows), ({}, [[]]),
                             ({"total_row_count": 21}, rows * 21)):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                self.read({**base, **change}, data)

    def test_inline_bytes_reconcile_when_reported(self):
        chunk = {"chunk_index": 0, "row_offset": 0, "row_count": 1, "byte_count": 8}
        rows = [["x"]]
        for manifest in ({"chunks": [chunk]}, {"total_byte_count": 8},
                         {"chunks": [chunk], "total_byte_count": 8}):
            self.assertEqual(self.read(manifest, rows), rows)
        for bad in (True, -1, None, "8", 7, 8.0):
            for manifest in ({"total_byte_count": bad, "chunks": [chunk]},
                             {"total_byte_count": 8, "chunks": [dict(chunk, byte_count=bad)]}):
                with self.subTest(manifest=manifest), self.assertRaises(RuntimeError):
                    self.read(manifest, rows)

    def test_empty_external_links_do_not_hide_pagination_or_reject_inline_rows(self):
        data = {"data_array": [["1"]], "external_links": []}
        self.assertEqual(refresh.statement_rows({"result": data}), [["1"]])
        for override in ({"external_links": [{}]}, {"external_links": {}},
                         {"external_links": ""}, {"next_chunk_index": 1},
                         {"next_chunk_internal_link": "more"}):
            with self.subTest(override=override), self.assertRaises(RuntimeError):
                refresh.statement_rows({"result": {**data, **override}})

    def test_inline_result_bytes_also_match_manifest(self):
        for value in (False, 2, "1", -1, None):
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                refresh.statement_rows({"manifest": {"total_byte_count": 1},
                                        "result": {"byte_count": value, "data_array": [["x"]]}})
